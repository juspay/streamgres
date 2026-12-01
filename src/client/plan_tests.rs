use std::collections::HashSet;

use super::*;
use crate::ivm::QueryPart;
use crate::model::{Join, Order, OrderBy, PageRead, Where};

/// `table WHERE filter`, pkey-ordered, with `limit`.
fn node(table: &str, filter: Where, limit: u32) -> SingleTableReadQuery {
    SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), limit)
}

/// `messages WHERE EXISTS(conversations WHERE channelId = 'c1')`, the
/// EXISTS named in the filter, with the conversations part hidden.
fn messages_in_channel(limit: u32) -> Translated {
    messages_in("c1", limit)
}

/// [`messages_in_channel`] for the channel `channel`.
fn messages_in(channel: &str, limit: u32) -> Translated {
    let conversations = MultiTableReadQuery::single(node(
        "conversations",
        Where::condition("channelId", ComparisonOperator::EQ, channel),
        u32::MAX,
    ));
    let query = MultiTableReadQuery::new(
        node("messages", Where::exists("conversationId", 0), limit),
        vec![Join::inner(
            conversations,
            "conversationId",
            "conversationId",
        )],
    );
    Translated {
        query,
        hidden: HashSet::from([QueryPart::join(0)]),
        uncursored: None,
    }
}

/// Drive `planner` with the counts by table name — `alone` for every
/// node, `narrowed` for the nodes with inner subs (a table missing
/// there is narrowed to its alone count: its subs cut nothing) —
/// returning the tables it counted alone (in the order it asked) and
/// its decision.
fn drive(
    mut planner: Planner,
    alone: &[(&str, u64)],
    narrowed: &[(&str, u64)],
) -> (Vec<String>, Result<MultiTableReadQuery, String>) {
    let wanted = planner.counts();
    let asked: Vec<String> = wanted
        .iter()
        .filter(|count| !count.narrowed)
        .map(|count| count.query.main_table.table.to_string())
        .collect();
    let of = |answers: &[(&str, u64)], table: &str| {
        answers
            .iter()
            .find(|(named, _)| *named == table)
            .map(|(_, rows)| *rows)
    };
    for count in &wanted {
        assert_eq!(
            count.cap,
            planner.policy.limit + 1,
            "the cap is the limit plus one"
        );
        assert_eq!(count.query.main_table.limit, u32::MAX, "no LIMIT counted");
        let table = count.query.main_table.table.as_str();
        let rows = match count.narrowed {
            true => of(narrowed, table).or_else(|| of(alone, table)),
            false => of(alone, table),
        }
        .unwrap_or_else(|| panic!("no answer for {table}"));
        planner.answer(count.node, count.narrowed, rows);
    }
    (asked, planner.decide())
}

/// The policy with `limit`, preferring `preferred`.
fn policy(limit: u64, preferred: Side) -> Policy {
    Policy { limit, preferred }
}

/// A node with inner subs is counted twice, alone (its `EXISTS`
/// leaves taken as true, no joins) and narrowed (its subtree, the
/// filter as it stands); a leaf once; a `LIMIT` never.
#[test]
fn a_node_is_counted_alone_and_narrowed() {
    let filter = Where::AND(vec![
        Where::condition("status", ComparisonOperator::EQ, "OPEN"),
        Where::OR(vec![
            Where::condition("visibility", ComparisonOperator::EQ, "PUBLIC"),
            Where::exists("id", 0),
        ]),
    ]);
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", filter.clone(), 50),
        vec![Join::inner(users, "id", "ticketId")],
    );
    let planner = Planner::new(query.clone(), policy(100, Side::Child));
    let counts = planner.counts();
    assert_eq!(counts.len(), 3);
    assert_eq!((counts[0].node, counts[0].narrowed), (0, false));
    assert_eq!(
        counts[0].query.main_table.filter,
        Where::AND(vec![Where::condition(
            "status",
            ComparisonOperator::EQ,
            "OPEN"
        )])
    );
    assert!(counts[0].query.joins.is_empty());
    assert_eq!((counts[1].node, counts[1].narrowed), (0, true));
    assert_eq!(counts[1].query.main_table.filter, filter);
    assert_eq!(counts[1].query.main_table.limit, u32::MAX);
    assert_eq!(counts[1].query.joins, query.joins);
    assert_eq!((counts[2].node, counts[2].narrowed), (1, false));
    assert!(counts.iter().all(|count| count.cap == 101));
}

/// A page that drives is read in batches whatever its alone count —
/// one row or a hundred, never whole; a page a sub drives, and a node
/// without a page, are left as translated too.
#[test]
fn a_driving_page_is_read_in_batches_whatever_its_count() {
    let policy = policy(100, Side::Parent);
    for messages in [1, 10, 11, 100] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(50).query, policy),
            &[("messages", messages), ("conversations", 101)],
            &[],
        );
        let planned = outcome.expect("planned");
        assert_eq!(planned.joins[0].driver, Driver::Main, "the page drives");
        assert_eq!(planned.page, PageRead::Batched, "a page of {messages} rows");
    }
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(50).query, policy),
        &[("messages", 50), ("conversations", 3)],
        &[("messages", 5)],
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Sub, "the sub drives");
    assert_eq!(planned.page, PageRead::Batched, "left as translated");
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(u32::MAX).query, policy),
        &[("messages", 5), ("conversations", 101)],
        &[],
    );
    assert_eq!(
        outcome.expect("planned").page,
        PageRead::Batched,
        "no page, nothing to batch"
    );
}

/// A query without joins is registered as it is with nothing counted.
#[test]
fn nothing_to_plan_without_joins() {
    let plain = MultiTableReadQuery::single(node("tickets", Where::AND(Vec::new()), u32::MAX));
    let (asked, outcome) = drive(
        Planner::new(plain.clone(), policy(10, Side::Child)),
        &[],
        &[],
    );
    assert!(asked.is_empty());
    assert_eq!(outcome.expect("kept"), plain);
}

/// Both sides are counted in one batch; a child that cuts the parent
/// down keeps the tree as translated (the sub drives, as
/// `whereExists` does).
#[test]
fn a_small_child_keeps_the_tree() {
    let translated = messages_in_channel(u32::MAX);
    let (asked, outcome) = drive(
        Planner::new(translated.query.clone(), policy(100, Side::Child)),
        &[("messages", 40), ("conversations", 7)],
        &[("messages", 10)],
    );
    assert_eq!(asked, vec!["messages", "conversations"]);
    let kept = outcome.expect("kept");
    assert_eq!(kept, translated.query);
    assert_eq!(kept.joins[0].driver, Driver::Sub);
}

/// The child is too big and the parent fits: the edge is flipped to
/// the parent, which is read whole and drives the child; the root,
/// the filter and the hidden part stay where they were.
#[test]
fn a_big_child_and_a_small_parent_flip_the_edge() {
    let translated = messages_in_channel(u32::MAX);
    let (asked, outcome) = drive(
        Planner::new(translated.query.clone(), policy(100, Side::Child)),
        &[("messages", 40), ("conversations", 101)],
        &[],
    );
    assert_eq!(asked, vec!["messages", "conversations"]);
    let planned = outcome.expect("planned");
    assert_eq!(planned.main_table, translated.query.main_table);
    assert_eq!(planned.joins[0].driver, Driver::Main);
    assert!(planned.joins[0].is_inner);
    assert_eq!(planned.joins[0].sub, translated.query.joins[0].sub);
}

/// Both sides over the limit, the child cutting the parent down to
/// nothing under it: refused, naming both. A parent narrowed within
/// the limit by a child over it is refused too: the child cannot be
/// read whole to narrow it.
#[test]
fn two_big_sides_are_refused() {
    let (_, outcome) = drive(
        Planner::new(
            messages_in_channel(u32::MAX).query,
            policy(100, Side::Child),
        ),
        &[("messages", 101), ("conversations", 101)],
        &[],
    );
    let reason = outcome.expect_err("refused");
    assert!(
        reason.contains("conversations holds more than 100"),
        "{reason}"
    );
    assert!(reason.contains("messages holds more than 100"), "{reason}");
    let (_, outcome) = drive(
        Planner::new(
            messages_in_channel(u32::MAX).query,
            policy(100, Side::Child),
        ),
        &[("messages", 101), ("conversations", 101)],
        &[("messages", 5)],
    );
    assert!(outcome.is_err(), "no bounded side to read whole");
}

/// A root with a page is counted like any node, on its filter without
/// the page; a child too big to restrict it is driven by the page
/// (the engine keeps the page to the rows the child admits), whether
/// the page's own count fits or not.
#[test]
fn a_paged_root_drives_a_big_child() {
    for messages in [40, 101] {
        let (asked, outcome) = drive(
            Planner::new(messages_in_channel(50).query, policy(100, Side::Child)),
            &[("messages", messages), ("conversations", 101)],
            &[],
        );
        assert_eq!(asked, vec!["messages", "conversations"]);
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            Driver::Main,
            "{messages} messages"
        );
    }
}

/// `messages WHERE <own> LIMIT limit` under `EXISTS conversations
/// (EXISTS channels)`: the access rule of a message.
fn message_under_the_access_rule(limit: u32) -> MultiTableReadQuery {
    let channels = MultiTableReadQuery::single(node(
        "channels",
        Where::condition("workspaceId", ComparisonOperator::EQ, "w"),
        u32::MAX,
    ));
    let conversations = MultiTableReadQuery::new(
        node("conversations", Where::exists("channelId", 0), u32::MAX),
        vec![Join::inner(channels, "channelId", "id")],
    );
    MultiTableReadQuery::new(
        node(
            "messages",
            Where::AND(vec![
                Where::condition("id", ComparisonOperator::EQ, "m1"),
                Where::exists("conversationId", 0),
            ]),
            limit,
        ),
        vec![Join::inner(
            conversations,
            "conversationId",
            "conversationId",
        )],
    )
}

/// `messages WHERE id = ? LIMIT 1` under the access rule, the
/// conversations huge (sixty of them under the channels), the
/// channels few. The page, one row alone, drives the conversations —
/// no sub costs less than one row — and the conversations, driven
/// from above, drive the channels in turn: every link is read
/// narrowed from the row outwards. The channels never drive the
/// conversations (every conversation of every channel) into the page.
#[test]
fn a_page_of_one_row_drives_the_rule_from_the_row_outwards() {
    let (asked, outcome) = drive(
        Planner::new(message_under_the_access_rule(1), policy(100, Side::Parent)),
        &[("messages", 1), ("conversations", 101), ("channels", 20)],
        &[("conversations", 60)],
    );
    assert_eq!(asked, vec!["messages", "conversations", "channels"]);
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Main, "the page drives");
    assert_eq!(
        planned.joins[0].sub.joins[0].driver,
        Driver::Main,
        "the conversation it reaches drives the channels"
    );
}

/// The same rule under an unpaged root of five rows: nothing cuts
/// five rows down for less than five, so the root drives, and the
/// node driven from above drives the edges below it however small
/// the sub's own count is (a conversation's messages reach one
/// conversation, whatever the table holds).
#[test]
fn a_node_driven_from_above_drives_below() {
    for preferred in [Side::Parent, Side::Child] {
        let (_, outcome) = drive(
            Planner::new(
                message_under_the_access_rule(u32::MAX),
                policy(100, preferred),
            ),
            &[("messages", 5), ("conversations", 90), ("channels", 3)],
            &[],
        );
        let planned = outcome.expect("planned");
        assert_eq!(planned.joins[0].driver, Driver::Main, "{preferred:?}");
        assert_eq!(
            planned.joins[0].sub.joins[0].driver,
            Driver::Main,
            "{preferred:?}"
        );
    }
}

/// With nothing small at the root the rule's own side is all there
/// is: the three channels cut the conversations to thirty, and those
/// cut the messages to eighty, so the channels drive the
/// conversations and those the messages, the holds adding up along
/// the chain (thirty-three, then a hundred and thirteen) — a chain's
/// total may exceed the limit, each node's rows stay within it.
#[test]
fn a_big_root_is_driven_from_the_small_end_of_the_chain() {
    let (_, outcome) = drive(
        Planner::new(
            message_under_the_access_rule(u32::MAX),
            policy(100, Side::Parent),
        ),
        &[("messages", 101), ("conversations", 101), ("channels", 3)],
        &[("messages", 80), ("conversations", 30)],
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Sub);
    assert_eq!(planned.joins[0].sub.joins[0].driver, Driver::Sub);
}

/// A paged root whose alone count is over the limit is driven by a
/// child that fits, whichever side is preferred, whether the child
/// narrows it within the limit or not: the page holds its window at
/// most, so the child restricts it inside its own filter.
#[test]
fn a_paged_root_is_driven_by_a_small_child() {
    for preferred in [Side::Parent, Side::Child] {
        for narrowed in [40, 101] {
            let (_, outcome) = drive(
                Planner::new(messages_in_channel(50).query, policy(100, preferred)),
                &[("messages", 101), ("conversations", 5)],
                &[("messages", narrowed)],
            );
            assert_eq!(
                outcome.expect("planned").joins[0].driver,
                Driver::Sub,
                "the page is over the limit, so the child drives ({preferred:?}, narrowed to {narrowed})"
            );
        }
    }
}

/// A page and a fitting child compare by what each plan holds: a
/// page of three rows drives a child of five (the child would hold
/// eight to show three); a page of fifty cut to ten by that child is
/// driven by it (fifteen against fifty); and a page gets no
/// preferred-side allowance, so a tie goes to the child.
#[test]
fn a_page_and_a_fitting_child_compare_strictly() {
    for (messages, narrowed, conversations, expected) in [
        (3, 3, 5, Driver::Main),
        (50, 10, 5, Driver::Sub),
        (10, 5, 5, Driver::Sub),
    ] {
        for preferred in [Side::Parent, Side::Child] {
            let (_, outcome) = drive(
                Planner::new(messages_in_channel(50).query, policy(100, preferred)),
                &[("messages", messages), ("conversations", conversations)],
                &[("messages", narrowed)],
            );
            assert_eq!(
                outcome.expect("planned").joins[0].driver,
                expected,
                "a page of {messages} narrowed to {narrowed} against {conversations}, preferring {preferred:?}"
            );
        }
    }
}

/// The canvas rule: `canvases WHERE <own>
/// AND (createdBy = me OR EXISTS participants OR visibility = PUBLIC)
/// AND EXISTS users LIMIT limit`, the participants `userId = me OR
/// EXISTS group(EXISTS member = me) OR EXISTS channel(EXISTS member =
/// me)`.
fn canvases_under_the_rule(own: Where, limit: u32) -> MultiTableReadQuery {
    let memberships = MultiTableReadQuery::single(node(
        "channel_participants",
        Where::condition("userId", ComparisonOperator::EQ, "me"),
        u32::MAX,
    ));
    let channels = MultiTableReadQuery::new(
        node("channels", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(memberships, "id", "channelId")],
    );
    let mappings = MultiTableReadQuery::single(node(
        "user_group_mappings",
        Where::condition("userId", ComparisonOperator::EQ, "me"),
        u32::MAX,
    ));
    let groups = MultiTableReadQuery::new(
        node("user_groups", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(mappings, "id", "groupId")],
    );
    let participants = MultiTableReadQuery::new(
        node(
            "canvas_participants",
            Where::OR(vec![
                Where::condition("userId", ComparisonOperator::EQ, "me"),
                Where::exists("groupId", 0),
                Where::exists("channelId", 1),
            ]),
            u32::MAX,
        ),
        vec![
            Join::inner(groups, "groupId", "id"),
            Join::inner(channels, "channelId", "id"),
        ],
    );
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    MultiTableReadQuery::new(
        node(
            "canvases",
            Where::AND(vec![
                own,
                Where::OR(vec![
                    Where::condition("createdBy", ComparisonOperator::EQ, "me"),
                    Where::exists("id", 0),
                    Where::condition("visibility", ComparisonOperator::EQ, "PUBLIC"),
                ]),
                Where::exists("createdBy", 1),
            ]),
            limit,
        ),
        vec![
            Join::inner(participants, "id", "canvasId"),
            Join::inner(users, "createdBy", "id"),
        ],
    )
}

/// `canvases WHERE id = ? LIMIT 1` under the canvas rule as the rig
/// holds it: the participants (an `EXISTS` inside an `OR`, so alone
/// they are the whole table, 25 100) reach user groups and channels
/// (44 066) and the channels their memberships; a second `EXISTS` on
/// users. With the page counted at one row, every inner edge is
/// driven from the page outwards, however small the leaves: nothing
/// costs less than the one row.
#[test]
fn a_one_row_page_drives_the_canvas_rule_from_the_row_outwards() {
    let query = canvases_under_the_rule(Where::condition("id", ComparisonOperator::EQ, "cv1"), 1);
    let (asked, outcome) = drive(
        Planner::new(query, policy(20_000, Side::Parent)),
        &[
            ("canvases", 1),
            ("canvas_participants", 20_001),
            ("user_groups", 42),
            ("user_group_mappings", 5),
            ("channels", 20_001),
            ("channel_participants", 52),
            ("users", 2_000),
        ],
        &[
            ("canvases", 1),
            ("canvas_participants", 700),
            ("user_groups", 5),
            ("channels", 52),
        ],
    );
    assert_eq!(
        asked,
        vec![
            "canvases",
            "canvas_participants",
            "user_groups",
            "user_group_mappings",
            "channels",
            "channel_participants",
            "users"
        ]
    );
    let planned = outcome.expect("served");
    assert_eq!(
        planned.joins[0].driver,
        Driver::Main,
        "the page drives the participants"
    );
    assert_eq!(planned.joins[1].driver, Driver::Main, "and the users");
    let participants = &planned.joins[0].sub;
    assert_eq!(
        participants.joins[0].driver,
        Driver::Main,
        "the participants drive the groups"
    );
    assert_eq!(
        participants.joins[1].driver,
        Driver::Main,
        "and the channels"
    );
    assert_eq!(
        participants.joins[1].sub.joins[0].driver,
        Driver::Main,
        "and the channels their memberships"
    );
    assert!(page_drives(&planned));
}

/// The reader's canvases, a page of twenty over twenty thousand, as
/// the sandbox holds them: alone, every node but the leaves is its
/// whole table; narrowed, the reader's five group memberships cut
/// the groups to five, their fifty channel memberships the channels
/// to fifty, those the participations to seven hundred and those the
/// canvases to eight hundred. So the leaves drive all the way up,
/// the users too under the page (every bounded sub drives a page, so
/// its window is exact), and the page drives nothing: one read of
/// twenty canvases in place of a walk of the table.
#[test]
fn a_page_is_driven_from_the_leaves_that_cut_it_down() {
    let query = canvases_under_the_rule(Where::AND(Vec::new()), 20);
    let sandbox = Policy {
        limit: 100_000,
        preferred: Side::Parent,
    };
    let (_, outcome) = drive(
        Planner::new(query, sandbox),
        &[
            ("canvases", 20_000),
            ("canvas_participants", 50_000),
            ("user_groups", 300),
            ("user_group_mappings", 5),
            ("channels", 44_000),
            ("channel_participants", 50),
            ("users", 3_694),
        ],
        &[
            ("canvases", 800),
            ("canvas_participants", 700),
            ("user_groups", 5),
            ("channels", 50),
        ],
    );
    let planned = outcome.expect("served");
    assert_eq!(
        planned.joins[0].driver,
        Driver::Sub,
        "the participants drive the page"
    );
    assert_eq!(planned.joins[1].driver, Driver::Sub, "the users too");
    let participants = &planned.joins[0].sub;
    assert_eq!(
        participants.joins[0].driver,
        Driver::Sub,
        "the groups drive the participants"
    );
    assert_eq!(
        participants.joins[1].driver,
        Driver::Sub,
        "the channels too"
    );
    assert_eq!(
        participants.joins[0].sub.joins[0].driver,
        Driver::Sub,
        "the group memberships drive the groups"
    );
    assert_eq!(
        participants.joins[1].sub.joins[0].driver,
        Driver::Sub,
        "the channel memberships drive the channels"
    );
    assert!(!page_drives(&planned), "the page drives nothing");
    assert_eq!(planned.page, PageRead::Batched, "left as translated");
}

/// The DM list: a page of twenty channel stats over forty thousand
/// under `EXISTS channel(type IN (DM, GROUP_DM) AND EXISTS member =
/// me)`. Alone the channels are forty-four thousand; the reader's
/// fifty memberships cut them to fifty, and those the stats to fifty:
/// the memberships drive the channels and the channels the page.
#[test]
fn the_dm_list_is_driven_by_the_readers_channels() {
    let memberships = MultiTableReadQuery::single(node(
        "channel_participants",
        Where::condition("userId", ComparisonOperator::EQ, "me"),
        u32::MAX,
    ));
    let channels = MultiTableReadQuery::new(
        node(
            "channels",
            Where::AND(vec![
                Where::condition(
                    "scopeType",
                    ComparisonOperator::IN,
                    Value::List(vec!["DM".into(), "GROUP_DM".into()]),
                ),
                Where::exists("id", 0),
            ]),
            u32::MAX,
        ),
        vec![Join::inner(memberships, "id", "channelId")],
    );
    let query = MultiTableReadQuery::new(
        node("channel_stats", Where::exists("channelId", 0), 20),
        vec![Join::inner(channels, "channelId", "id")],
    );
    let (_, outcome) = drive(
        Planner::new(query, policy(100_000, Side::Parent)),
        &[
            ("channel_stats", 40_000),
            ("channels", 44_000),
            ("channel_participants", 50),
        ],
        &[("channel_stats", 50), ("channels", 50)],
    );
    let planned = outcome.expect("served");
    assert_eq!(planned.joins[0].driver, Driver::Sub);
    assert_eq!(planned.joins[0].sub.joins[0].driver, Driver::Sub);
    assert!(!page_drives(&planned));
}

/// The preferred side gets no allowance: the plan that holds less
/// wins however slightly, and the preferred side decides a tie only.
#[test]
fn the_preferred_side_breaks_a_tie_only() {
    for (messages, narrowed, conversations, preferred, expected) in [
        (40, 25, 5, Side::Parent, Driver::Sub),
        (30, 25, 5, Side::Parent, Driver::Main),
        (30, 25, 5, Side::Child, Driver::Sub),
        (0, 0, 0, Side::Parent, Driver::Main),
        (0, 0, 0, Side::Child, Driver::Sub),
    ] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(u32::MAX).query, policy(100, preferred)),
            &[("messages", messages), ("conversations", conversations)],
            &[("messages", narrowed)],
        );
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            expected,
            "{messages} messages narrowed to {narrowed}, {conversations} conversations, preferring {preferred:?}"
        );
    }
}

/// `messages WHERE EXISTS channels AND EXISTS users`, a thousand
/// messages cut to a hundred by the two: a required sub drives when
/// it costs no more than what the node keeps with the drivers before
/// it (fifty channels against a hundred; then eight hundred users
/// against a hundred and fifty, gated; a hundred users, driving);
/// with the channels over the limit the users drive alone, being all
/// there is; and subs that cut nothing down are driven by the node.
#[test]
fn a_required_sub_drives_when_it_costs_no_more_than_the_node_keeps() {
    let channels = MultiTableReadQuery::single(node("channels", Where::AND(Vec::new()), u32::MAX));
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node(
            "messages",
            Where::AND(vec![
                Where::exists("channelId", 0),
                Where::exists("senderId", 1),
            ]),
            u32::MAX,
        ),
        vec![
            Join::inner(channels, "channelId", "id"),
            Join::inner(users, "senderId", "id"),
        ],
    );
    for (narrowed, channels, users, expected) in [
        (100, 50, 800, [Driver::Sub, Driver::Main]),
        (100, 50, 100, [Driver::Sub, Driver::Sub]),
        (100, 1_001, 800, [Driver::Main, Driver::Sub]),
        (1_000, 50, 100, [Driver::Main, Driver::Main]),
    ] {
        let (_, outcome) = drive(
            Planner::new(query.clone(), policy(1_000, Side::Parent)),
            &[
                ("messages", 1_000),
                ("channels", channels),
                ("users", users),
            ],
            &[("messages", narrowed)],
        );
        let planned = outcome.expect("planned");
        assert_eq!(
            [planned.joins[0].driver, planned.joins[1].driver],
            expected,
            "1000 messages narrowed to {narrowed}, {channels} channels, {users} users"
        );
    }
}

/// `messages WHERE status = ? OR EXISTS channels`: a sub under an
/// `OR` cuts the node down only if it drives, so with the channels
/// over the limit the node is read whole (five hundred messages),
/// and with the channels within it they drive (a hundred and ten
/// against five hundred); a page over the limit under such a sub is
/// still served, the page driving.
#[test]
fn a_sub_under_an_or_too_big_to_drive_leaves_the_node_whole() {
    let query = |limit: u32| {
        MultiTableReadQuery::new(
            node(
                "messages",
                Where::OR(vec![
                    Where::condition("status", ComparisonOperator::EQ, "pinned"),
                    Where::exists("channelId", 0),
                ]),
                limit,
            ),
            vec![Join::inner(
                MultiTableReadQuery::single(node("channels", Where::AND(Vec::new()), u32::MAX)),
                "channelId",
                "id",
            )],
        )
    };
    for (channels, expected) in [(1_001, Driver::Main), (100, Driver::Sub)] {
        let (_, outcome) = drive(
            Planner::new(query(u32::MAX), policy(1_000, Side::Child)),
            &[("messages", 500), ("channels", channels)],
            &[("messages", 10)],
        );
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            expected,
            "{channels} channels"
        );
    }
    let (_, outcome) = drive(
        Planner::new(query(20), policy(1_000, Side::Child)),
        &[("messages", 1_001), ("channels", 1_001)],
        &[("messages", 10)],
    );
    let planned = outcome.expect("served");
    assert_eq!(planned.joins[0].driver, Driver::Main);
    assert!(page_drives(&planned));
}

/// A planned page that drives is reported as such, at any depth.
#[test]
fn a_driving_page_is_reported() {
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(50).query, policy(100, Side::Child)),
        &[("messages", 101), ("conversations", 101)],
        &[],
    );
    assert!(page_drives(&outcome.expect("planned")));
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(50).query, policy(100, Side::Child)),
        &[("messages", 101), ("conversations", 5)],
        &[("messages", 30)],
    );
    assert!(!page_drives(&outcome.expect("planned")));
}

/// Preferring the parent when it is too big falls back to the child.
#[test]
fn a_preferred_parent_too_big_falls_back_to_the_child() {
    let (_, outcome) = drive(
        Planner::new(
            messages_in_channel(u32::MAX).query,
            policy(100, Side::Parent),
        ),
        &[("messages", 101), ("conversations", 5)],
        &[("messages", 50)],
    );
    assert_eq!(outcome.expect("planned").joins[0].driver, Driver::Sub);
}

/// A LEFT join's root is read whole: over the limit it is refused,
/// and the LEFT child, driven by construction, is never counted.
#[test]
fn a_big_left_root_is_refused() {
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", Where::AND(Vec::new()), u32::MAX),
        vec![Join::left(users, "assigned_to", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, policy(100, Side::Child)),
        &[("tickets", 101)],
        &[],
    );
    assert_eq!(asked, vec!["tickets"]);
    let reason = outcome.expect_err("refused");
    assert!(reason.contains("tickets holds more than 100"), "{reason}");
}

/// A paged root with LEFT joins is counted but holds its window: over
/// the limit it is still served.
#[test]
fn a_paged_left_root_is_bounded_by_its_window() {
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", Where::AND(Vec::new()), 50),
        vec![Join::left(users, "assigned_to", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, policy(100, Side::Child)),
        &[("tickets", 101)],
        &[],
    );
    assert_eq!(asked, vec!["tickets"]);
    assert!(outcome.is_ok());
}

/// A node is decided with all its subs at once: the sub that cuts it
/// down drives it, the sub over the limit is driven by it, the LEFT
/// edge and the leaves stay put.
#[test]
fn a_node_is_decided_with_all_its_subs_at_once() {
    let channels = MultiTableReadQuery::single(node("channels", Where::AND(Vec::new()), u32::MAX));
    let users = MultiTableReadQuery::single(node("users", Where::AND(Vec::new()), u32::MAX));
    let attachments =
        MultiTableReadQuery::single(node("attachments", Where::AND(Vec::new()), u32::MAX));
    let filter = Where::AND(vec![
        Where::exists("channelId", 0),
        Where::exists("senderId", 1),
    ]);
    let query = MultiTableReadQuery::new(
        node("messages", filter.clone(), u32::MAX),
        vec![
            Join::left(attachments, "id", "messageId"),
            Join::inner(channels, "channelId", "id"),
            Join::inner(users, "senderId", "id"),
        ],
    );
    let (asked, outcome) = drive(
        Planner::new(query, policy(100, Side::Child)),
        &[("messages", 40), ("channels", 101), ("users", 5)],
        &[("messages", 20)],
    );
    assert_eq!(asked, vec!["messages", "channels", "users"]);
    let planned = outcome.expect("planned");
    assert_eq!(planned.main_table.filter, filter, "the leaves stay");
    assert_eq!(planned.joins[0].driver, Driver::Main);
    assert!(!planned.joins[0].is_inner, "the LEFT edge is untouched");
    assert_eq!(
        planned.joins[1].driver,
        Driver::Main,
        "channels is too big to drive"
    );
    assert_eq!(
        planned.joins[2].driver,
        Driver::Sub,
        "users drives, cutting the messages to twenty"
    );
}

/// Under a LEFT child nothing is compared or counted: the child is
/// driven by its parent, so it drives its own inner sub, whatever the
/// sub holds.
#[test]
fn a_nested_inner_edge_is_planned_too() {
    let members = MultiTableReadQuery::single(node("members", Where::AND(Vec::new()), u32::MAX));
    let project = MultiTableReadQuery::new(
        node("projects", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(members, "id", "projectId")],
    );
    let query = MultiTableReadQuery::new(
        node("tickets", Where::AND(Vec::new()), u32::MAX),
        vec![Join::left(project, "projectId", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, policy(100, Side::Child)),
        &[("tickets", 30), ("members", 101)],
        &[],
    );
    assert_eq!(
        asked,
        vec!["tickets"],
        "the LEFT child is driven, so neither it nor anything below it is counted"
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].sub.joins[0].driver, Driver::Main);
}

/// The counts are reported per node, `table alone/narrowed`, a count
/// past the limit as `>limit`.
#[test]
fn the_counts_are_reported() {
    let mut planner = Planner::new(messages_in_channel(50).query, policy(100, Side::Child));
    planner.answer(0, false, 101);
    planner.answer(0, true, 30);
    planner.answer(1, false, 5);
    assert_eq!(planner.report(), "messages >100/30, conversations 5");
}

/// The cache answers a repeat, expires, and evicts the least recently
/// used decision at capacity.
#[test]
fn the_cache_remembers_decisions() {
    let cache = PlanCache::new(Duration::from_secs(60), 2);
    let first = messages_in_channel(u32::MAX).query;
    let second = messages_in_channel(50).query;
    let third = messages_in_channel(7).query;
    assert!(cache.get(&first).is_none());
    cache.put(first.clone(), Ok(first.clone()));
    cache.put(second.clone(), Err("no".to_owned()));
    assert_eq!(cache.get(&first), Some(Ok(first.clone())));
    assert_eq!(cache.get(&second), Some(Err("no".to_owned())));
    assert!(cache.get(&first).is_some(), "touch the first again");
    cache.put(third.clone(), Ok(third.clone()));
    assert_eq!(cache.len(), 2);
    assert!(cache.get(&first).is_some(), "recently used, kept");
    assert!(cache.get(&second).is_none(), "least recently used, evicted");

    let brief = PlanCache::new(Duration::from_millis(0), 10);
    brief.put(first.clone(), Ok(first.clone()));
    std::thread::sleep(Duration::from_millis(2));
    assert!(brief.get(&first).is_none(), "expired");
}

/// A store whose every count answers `rows`, keeping how many it
/// answered; it holds no rows to read.
struct Counting {
    rows: u64,
    counts: std::cell::Cell<usize>,
    estimate: Option<u64>,
    estimates: std::cell::Cell<usize>,
    estimated: std::cell::RefCell<Vec<MultiTableReadQuery>>,
}

impl Counting {
    /// `rows` to every count, nothing estimated.
    fn new(rows: u64) -> Self {
        Counting {
            rows,
            counts: std::cell::Cell::new(0),
            estimate: None,
            estimates: std::cell::Cell::new(0),
            estimated: std::cell::RefCell::new(Vec::new()),
        }
    }
}

impl Storage for Counting {
    /// Nothing.
    async fn select(
        &self,
        _query: &SingleTableReadQuery,
    ) -> Result<crate::model::Snapshot, crate::sync::StorageError> {
        Ok(crate::model::Snapshot {
            rows: Vec::new(),
            at: crate::model::Position::default(),
        })
    }

    /// `rows`, counted.
    async fn count(
        &self,
        _query: &MultiTableReadQuery,
        cap: u64,
    ) -> Result<u64, crate::sync::StorageError> {
        self.counts.set(self.counts.get() + 1);
        Ok(self.rows.min(cap))
    }

    /// `estimate`, or the error that there is none.
    async fn estimate(
        &self,
        query: &MultiTableReadQuery,
        cap: u64,
    ) -> Result<u64, crate::sync::StorageError> {
        self.estimates.set(self.estimates.get() + 1);
        self.estimated.borrow_mut().push(query.clone());
        self.estimate
            .map(|rows| rows.min(cap))
            .ok_or_else(|| crate::sync::StorageError("no estimate".to_owned()))
    }

    /// Nothing to follow.
    fn advance(&self, _feed: crate::model::Position) {}

    /// Always current.
    fn floor(&self) -> crate::model::Position {
        crate::model::Position::default()
    }
}

/// Run `future` to completion on a runtime of its own.
fn run<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(future)
}

/// A plan made on other numbers is held on this planner's counts: the
/// counts' own plan holds what the planner chose for it, and a plan
/// that read the messages whole (as an estimate of 20 of them would
/// have it) holds all 900 of them.
#[test]
fn a_plan_made_on_other_numbers_is_held_on_these_counts() {
    let translated = messages_in_channel(u32::MAX);
    let counted = |messages: u64| {
        let mut planner = Planner::new(translated.query.clone(), policy(1000, Side::Parent));
        for count in planner.counts() {
            let rows = match (count.query.main_table.table.as_str(), count.narrowed) {
                ("messages", false) => messages,
                ("messages", true) => 50,
                _ => 3,
            };
            planner.answer(count.node, count.narrowed, rows);
        }
        planner
    };
    let judge = counted(900);
    let by_counts = counted(900).decide().expect("planned");
    assert_eq!(
        by_counts.joins[0].driver,
        Driver::Sub,
        "53 driven against 900 whole"
    );
    assert_eq!(judge.hold_of(&by_counts), Some(53));
    let by_estimates = counted(20).decide().expect("planned");
    assert_eq!(
        by_estimates.joins[0].driver,
        Driver::Main,
        "20 whole against 53 driven"
    );
    assert_eq!(judge.hold_of(&by_estimates), Some(900));
    assert_eq!(counted(20).hold_of(&by_estimates), Some(20));
}

/// A size is asked of the storage's estimates and counted only when
/// it cannot be estimated.
#[test]
fn a_size_is_estimated_else_counted() {
    run(async {
        let sized = |estimate: Option<u64>| async move {
            let cache = PlanCache::new(Duration::from_secs(60), 10);
            let storage = Counting {
                estimate,
                ..Counting::new(5)
            };
            let planned = plan(
                "messagesIn",
                messages_in("c1", 50),
                policy(100, Side::Child),
                &cache,
                &storage,
            )
            .await
            .expect("planned");
            (storage.counts.get(), storage.estimates.get(), planned)
        };
        let (none, estimated, by_estimate) = sized(Some(7)).await;
        assert!(estimated > 0);
        assert_eq!(none, 0, "every size estimated, none counted");
        assert_eq!(by_estimate.query.joins[0].driver, Driver::Main);
        let (fell_back, tried, _) = sized(None).await;
        assert_eq!(
            (fell_back, tried),
            (estimated, estimated),
            "no estimate: each counted"
        );
    });
}

/// Every tree is sized on its own where clauses: another channel of
/// the same query is estimated again, and the same tree is answered
/// from the tree's outcome.
#[test]
fn a_plan_is_made_per_tree_not_per_name() {
    run(async {
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Counting {
            estimate: Some(7),
            ..Counting::new(5)
        };
        let policy = policy(100, Side::Child);
        plan("q", messages_in("c1", 50), policy, &cache, &storage)
            .await
            .expect("planned");
        let first = storage.estimates.get();
        assert!(first > 0);
        plan("q", messages_in("c2", 50), policy, &cache, &storage)
            .await
            .expect("planned");
        assert_eq!(
            storage.estimates.get(),
            2 * first,
            "another channel, estimated"
        );
        plan("q", messages_in("c1", 50), policy, &cache, &storage)
            .await
            .expect("planned");
        assert_eq!(
            storage.estimates.get(),
            2 * first,
            "the same tree, from its outcome"
        );
        assert_eq!(storage.counts.get(), 0);
    });
}

/// A page with a cursor is estimated as its uncursored tree, and
/// planned as it is.
#[test]
fn a_page_is_estimated_without_its_cursor() {
    run(async {
        let cursor = Where::condition("id", ComparisonOperator::GT, "m9");
        let mut turned = messages_in("c1", 50);
        turned.uncursored = Some(turned.query.clone());
        turned.query.main_table.filter =
            Where::AND(vec![turned.query.main_table.filter.clone(), cursor.clone()]);
        let has_cursor = |query: &MultiTableReadQuery| {
            query
                .main_table
                .filter
                .leaf_conditions()
                .into_iter()
                .any(|leaf| Where::Condition(leaf.clone()) == cursor)
        };
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Counting {
            estimate: Some(7),
            ..Counting::new(5)
        };
        let planned = plan("q", turned, policy(100, Side::Child), &cache, &storage)
            .await
            .expect("planned");
        assert!(has_cursor(&planned.query), "the plan keeps its cursor");
        let estimated = storage.estimated.borrow();
        assert!(!estimated.is_empty());
        assert!(
            estimated.iter().all(|query| !has_cursor(query)),
            "no estimate sees the cursor"
        );
    });
}

/// A refusal is remembered for its own tree only: other arguments of
/// the name are sized again, not refused on the first one's numbers;
/// the refused tree itself is answered from the cache.
#[test]
fn a_refusal_is_not_laid_onto_other_arguments() {
    run(async {
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Counting::new(101);
        let policy = policy(100, Side::Child);
        let refused = |channel: &'static str| messages_in(channel, u32::MAX);
        assert!(
            plan("q", refused("c1"), policy, &cache, &storage)
                .await
                .is_err()
        );
        let asked = storage.counts.get();
        assert!(
            plan("q", refused("c2"), policy, &cache, &storage)
                .await
                .is_err()
        );
        assert!(storage.counts.get() > asked, "sized again");
        let again = storage.counts.get();
        assert!(
            plan("q", refused("c2"), policy, &cache, &storage)
                .await
                .is_err()
        );
        assert_eq!(storage.counts.get(), again, "the same tree: from the cache");
    });
}
