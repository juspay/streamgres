use std::cell::Cell;

use tokio::task::LocalSet;

use super::*;
use crate::model::{Order, OrderBy, PageRead, Position, Snapshot, Where};

/// A node on `table` with `filter` and `limit`, ordered by its id.
fn node(table: &str, filter: Where, limit: u32) -> SingleTableReadQuery {
    SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::Asc), limit)
}

/// The messages of channel `c1` through their conversations, with `limit`.
fn messages_in_channel(limit: u32) -> MultiTableReadQuery {
    messages_in("c1", limit)
}

/// The messages of `channel` through their conversations, with `limit`.
fn messages_in(channel: &str, limit: u32) -> MultiTableReadQuery {
    let conversations = MultiTableReadQuery::single(node(
        "conversations",
        Where::condition("channelId", ComparisonOperator::Eq, channel),
        u32::MAX,
    ));
    MultiTableReadQuery::new(
        node("messages", Where::exists("conversationId", 0), limit),
        vec![Join::inner(
            conversations,
            "conversationId",
            "conversationId",
        )],
    )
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
            planner.limit + 1,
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

/// A node with inner subs is counted twice, alone (its `EXISTS`
/// leaves taken as true, no joins) and narrowed (its subtree, the
/// filter as it stands); a leaf once; a `LIMIT` never.
#[test]
fn a_node_is_counted_alone_and_narrowed() {
    let filter = Where::And(vec![
        Where::condition("status", ComparisonOperator::Eq, "OPEN"),
        Where::Or(vec![
            Where::condition("visibility", ComparisonOperator::Eq, "PUBLIC"),
            Where::exists("id", 0),
        ]),
    ]);
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", filter.clone(), 50),
        vec![Join::inner(users, "id", "ticketId")],
    );
    let planner = Planner::new(query.clone(), 100);
    let counts = planner.counts();
    assert_eq!(counts.len(), 3);
    assert_eq!((counts[0].node, counts[0].narrowed), (0, false));
    assert_eq!(
        counts[0].query.main_table.filter,
        Where::And(vec![Where::condition(
            "status",
            ComparisonOperator::Eq,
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
    let policy = 100;
    for messages in [1, 10, 11, 100] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(50), policy),
            &[("messages", messages), ("conversations", 101)],
            &[],
        );
        let planned = outcome.expect("planned");
        assert_eq!(planned.joins[0].driver, Driver::Main, "the page drives");
        assert_eq!(planned.page, PageRead::Batched, "a page of {messages} rows");
    }
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(50), policy),
        &[("messages", 50), ("conversations", 3)],
        &[("messages", 5)],
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Sub, "the sub drives");
    assert_eq!(planned.page, PageRead::Batched, "left as translated");
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(u32::MAX), policy),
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
    let plain = MultiTableReadQuery::single(node("tickets", Where::And(Vec::new()), u32::MAX));
    let (asked, outcome) = drive(
        Planner::new(plain.clone(), 10),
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
        Planner::new(translated.clone(), 100),
        &[("messages", 40), ("conversations", 7)],
        &[("messages", 10)],
    );
    assert_eq!(asked, vec!["messages", "conversations"]);
    let kept = outcome.expect("kept");
    assert_eq!(kept, translated);
    assert_eq!(kept.joins[0].driver, Driver::Sub);
}

/// The child is too big and the parent fits: the edge is flipped to
/// the parent, which is read whole and drives the child; the root,
/// the filter and the hidden part stay where they were.
#[test]
fn a_big_child_and_a_small_parent_flip_the_edge() {
    let translated = messages_in_channel(u32::MAX);
    let (asked, outcome) = drive(
        Planner::new(translated.clone(), 100),
        &[("messages", 40), ("conversations", 101)],
        &[],
    );
    assert_eq!(asked, vec!["messages", "conversations"]);
    let planned = outcome.expect("planned");
    assert_eq!(planned.main_table, translated.main_table);
    assert_eq!(planned.joins[0].driver, Driver::Main);
    assert!(planned.joins[0].is_inner);
    assert_eq!(planned.joins[0].sub, translated.joins[0].sub);
}

/// Both sides over the limit, the child cutting the parent down to
/// nothing under it: refused, naming both. A parent narrowed within
/// the limit by a child over it is refused too: the child cannot be
/// read whole to narrow it.
#[test]
fn two_big_sides_are_refused() {
    let (_, outcome) = drive(
        Planner::new(
            messages_in_channel(u32::MAX),
            100,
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
            messages_in_channel(u32::MAX),
            100,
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
            Planner::new(messages_in_channel(50), 100),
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
        Where::condition("workspaceId", ComparisonOperator::Eq, "w"),
        u32::MAX,
    ));
    let conversations = MultiTableReadQuery::new(
        node("conversations", Where::exists("channelId", 0), u32::MAX),
        vec![Join::inner(channels, "channelId", "id")],
    );
    MultiTableReadQuery::new(
        node(
            "messages",
            Where::And(vec![
                Where::condition("id", ComparisonOperator::Eq, "m1"),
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
        Planner::new(message_under_the_access_rule(1), 100),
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
    let (_, outcome) = drive(
        Planner::new(message_under_the_access_rule(u32::MAX), 100),
        &[("messages", 5), ("conversations", 90), ("channels", 3)],
        &[],
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Main);
    assert_eq!(planned.joins[0].sub.joins[0].driver, Driver::Main);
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
            100,
        ),
        &[("messages", 101), ("conversations", 101), ("channels", 3)],
        &[("messages", 80), ("conversations", 30)],
    );
    let planned = outcome.expect("planned");
    assert_eq!(planned.joins[0].driver, Driver::Sub);
    assert_eq!(planned.joins[0].sub.joins[0].driver, Driver::Sub);
}

/// A paged root whose alone count is over the limit is driven by a
/// child that fits, whether the child
/// narrows it within the limit or not: the page holds its window at
/// most, so the child restricts it inside its own filter.
#[test]
fn a_paged_root_is_driven_by_a_small_child() {
    for narrowed in [40, 101] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(50), 100),
            &[("messages", 101), ("conversations", 5)],
            &[("messages", narrowed)],
        );
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            Driver::Sub,
            "the page is over the limit, so the child drives (narrowed to {narrowed})"
        );
    }
}

/// A page and a fitting child compare by what each plan holds: a
/// page of three rows drives a child of five (the child would hold
/// eight to show three); a page of fifty cut to ten by that child is
/// driven by it (fifteen against fifty); and a page is never read
/// whole, so a tie goes to the child.
#[test]
fn a_page_and_a_fitting_child_compare_strictly() {
    for (messages, narrowed, conversations, expected) in [
        (3, 3, 5, Driver::Main),
        (50, 10, 5, Driver::Sub),
        (10, 5, 5, Driver::Sub),
    ] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(50), 100),
            &[("messages", messages), ("conversations", conversations)],
            &[("messages", narrowed)],
        );
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            expected,
            "a page of {messages} narrowed to {narrowed} against {conversations}"
        );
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
        Where::condition("userId", ComparisonOperator::Eq, "me"),
        u32::MAX,
    ));
    let channels = MultiTableReadQuery::new(
        node("channels", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(memberships, "id", "channelId")],
    );
    let mappings = MultiTableReadQuery::single(node(
        "user_group_mappings",
        Where::condition("userId", ComparisonOperator::Eq, "me"),
        u32::MAX,
    ));
    let groups = MultiTableReadQuery::new(
        node("user_groups", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(mappings, "id", "groupId")],
    );
    let participants = MultiTableReadQuery::new(
        node(
            "canvas_participants",
            Where::Or(vec![
                Where::condition("userId", ComparisonOperator::Eq, "me"),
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
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    MultiTableReadQuery::new(
        node(
            "canvases",
            Where::And(vec![
                own,
                Where::Or(vec![
                    Where::condition("createdBy", ComparisonOperator::Eq, "me"),
                    Where::exists("id", 0),
                    Where::condition("visibility", ComparisonOperator::Eq, "PUBLIC"),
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
    let query =
        canvases_under_the_rule(Where::condition("id", ComparisonOperator::Eq, "cv1"), 1);
    let (asked, outcome) = drive(
        Planner::new(query, 20_000),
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
    let query = canvases_under_the_rule(Where::And(Vec::new()), 20);
    let (_, outcome) = drive(
        Planner::new(query, 100_000),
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
        Where::condition("userId", ComparisonOperator::Eq, "me"),
        u32::MAX,
    ));
    let channels = MultiTableReadQuery::new(
        node(
            "channels",
            Where::And(vec![
                Where::condition(
                    "scopeType",
                    ComparisonOperator::In,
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
        Planner::new(query, 100_000),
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

/// The plan that holds fewer rows wins however slightly, and a tie reads the node whole.
#[test]
fn a_tie_reads_the_node_whole() {
    for (messages, narrowed, conversations, expected) in [
        (40, 25, 5, Driver::Sub),
        (30, 25, 5, Driver::Main),
        (0, 0, 0, Driver::Main),
    ] {
        let (_, outcome) = drive(
            Planner::new(messages_in_channel(u32::MAX), 100),
            &[("messages", messages), ("conversations", conversations)],
            &[("messages", narrowed)],
        );
        assert_eq!(
            outcome.expect("planned").joins[0].driver,
            expected,
            "{messages} messages narrowed to {narrowed}, {conversations} conversations"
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
    let channels =
        MultiTableReadQuery::single(node("channels", Where::And(Vec::new()), u32::MAX));
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node(
            "messages",
            Where::And(vec![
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
            Planner::new(query.clone(), 1_000),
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
                Where::Or(vec![
                    Where::condition("status", ComparisonOperator::Eq, "pinned"),
                    Where::exists("channelId", 0),
                ]),
                limit,
            ),
            vec![Join::inner(
                MultiTableReadQuery::single(node("channels", Where::And(Vec::new()), u32::MAX)),
                "channelId",
                "id",
            )],
        )
    };
    for (channels, expected) in [(1_001, Driver::Main), (100, Driver::Sub)] {
        let (_, outcome) = drive(
            Planner::new(query(u32::MAX), 1_000),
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
        Planner::new(query(20), 1_000),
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
        Planner::new(messages_in_channel(50), 100),
        &[("messages", 101), ("conversations", 101)],
        &[],
    );
    assert!(page_drives(&outcome.expect("planned")));
    let (_, outcome) = drive(
        Planner::new(messages_in_channel(50), 100),
        &[("messages", 101), ("conversations", 5)],
        &[("messages", 30)],
    );
    assert!(!page_drives(&outcome.expect("planned")));
}

/// A parent too big to read whole is driven by a child that fits.
#[test]
fn a_parent_too_big_is_driven_by_the_child() {
    let (_, outcome) = drive(
        Planner::new(
            messages_in_channel(u32::MAX),
            100,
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
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", Where::And(Vec::new()), u32::MAX),
        vec![Join::left(users, "assigned_to", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, 100),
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
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    let query = MultiTableReadQuery::new(
        node("tickets", Where::And(Vec::new()), 50),
        vec![Join::left(users, "assigned_to", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, 100),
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
    let channels =
        MultiTableReadQuery::single(node("channels", Where::And(Vec::new()), u32::MAX));
    let users = MultiTableReadQuery::single(node("users", Where::And(Vec::new()), u32::MAX));
    let attachments =
        MultiTableReadQuery::single(node("attachments", Where::And(Vec::new()), u32::MAX));
    let filter = Where::And(vec![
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
        Planner::new(query, 100),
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
    let members =
        MultiTableReadQuery::single(node("members", Where::And(Vec::new()), u32::MAX));
    let project = MultiTableReadQuery::new(
        node("projects", Where::exists("id", 0), u32::MAX),
        vec![Join::inner(members, "id", "projectId")],
    );
    let query = MultiTableReadQuery::new(
        node("tickets", Where::And(Vec::new()), u32::MAX),
        vec![Join::left(project, "projectId", "id")],
    );
    let (asked, outcome) = drive(
        Planner::new(query, 100),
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
    let mut planner = Planner::new(messages_in_channel(50), 100);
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
    let first = messages_in_channel(u32::MAX);
    let second = messages_in_channel(50);
    let third = messages_in_channel(7);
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


/// A store whose every size is `rows`, estimated when `estimate` says so, and that counts what it was asked.
struct Counting {
    rows: u64,
    counts: Cell<usize>,
    estimate: Option<u64>,
    estimates: Cell<usize>,
    fails: bool,
}

impl Counting {
    /// A store answering `rows` to every count and estimating nothing.
    fn new(rows: u64) -> Self {
        Counting {
            rows,
            counts: Cell::new(0),
            estimate: None,
            estimates: Cell::new(0),
            fails: false,
        }
    }
}

impl Storage for Counting {
    async fn select(&self, _query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        Ok(Snapshot {
            rows: Vec::new(),
            at: Position::default(),
        })
    }

    async fn count(&self, _query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        self.counts.set(self.counts.get() + 1);
        if self.fails {
            return Err(StorageError("the database went away".to_owned()));
        }
        Ok(self.rows.min(cap))
    }

    async fn estimate(&self, _query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        self.estimates.set(self.estimates.get() + 1);
        self.estimate
            .map(|rows| rows.min(cap))
            .ok_or_else(|| StorageError("no estimate".to_owned()))
    }

    fn advance(&self, _feed: Position) {}

    fn floor(&self) -> Position {
        Position::default()
    }
}

/// Runs `future` to completion on a local task set of its own.
fn run<T>(future: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    LocalSet::new().block_on(&runtime, future)
}

/// A size is estimated, and counted only when it cannot be estimated.
#[test]
fn a_size_is_estimated_else_counted() {
    run(async {
        let sized = |estimate: Option<u64>| async move {
            let cache = PlanCache::new(Duration::from_secs(60), 10);
            let storage = Rc::new(Counting {
                estimate,
                ..Counting::new(5)
            });
            let planned = plan(messages_in("c1", 50), 100, &cache, &storage)
                .await
                .expect("planned");
            (storage.counts.get(), storage.estimates.get(), planned)
        };
        let (none, estimated, by_estimate) = sized(Some(7)).await;
        assert!(estimated > 0);
        assert_eq!(none, 0, "every size estimated, none counted");
        assert_eq!(by_estimate.joins[0].driver, Driver::Main);
        let (fell_back, tried, _) = sized(None).await;
        assert_eq!((fell_back, tried), (estimated, estimated), "no estimate, so each is counted");
    });
}

/// Every tree is sized on its own literals: another channel is sized again, and the same tree comes from the cache.
#[test]
fn a_plan_is_made_per_tree() {
    run(async {
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Rc::new(Counting {
            estimate: Some(7),
            ..Counting::new(5)
        });
        plan(messages_in("c1", 50), 100, &cache, &storage)
            .await
            .expect("planned");
        let first = storage.estimates.get();
        assert!(first > 0);
        plan(messages_in("c2", 50), 100, &cache, &storage)
            .await
            .expect("planned");
        assert_eq!(storage.estimates.get(), 2 * first, "another channel is sized again");
        plan(messages_in("c1", 50), 100, &cache, &storage)
            .await
            .expect("planned");
        assert_eq!(storage.estimates.get(), 2 * first, "the same tree comes from the cache");
        assert_eq!(storage.counts.get(), 0);
    });
}

/// A refusal is remembered for its own tree only, so another channel is sized again.
#[test]
fn a_refusal_is_not_laid_onto_other_arguments() {
    run(async {
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Rc::new(Counting::new(101));
        let refused = |channel: &'static str| messages_in(channel, u32::MAX);
        let outcome = plan(refused("c1"), 100, &cache, &storage).await;
        assert!(matches!(outcome, Err(Unplanned::Refused(_))), "{outcome:?}");
        let asked = storage.counts.get();
        assert!(plan(refused("c2"), 100, &cache, &storage).await.is_err());
        assert!(storage.counts.get() > asked, "sized again");
        let again = storage.counts.get();
        assert!(plan(refused("c2"), 100, &cache, &storage).await.is_err());
        assert_eq!(storage.counts.get(), again, "the same tree comes from the cache");
    });
}

/// A failed size fails the plan without remembering it, so the next asking sizes the tree again.
#[test]
fn a_failed_size_is_not_remembered() {
    run(async {
        let cache = PlanCache::new(Duration::from_secs(60), 10);
        let storage = Rc::new(Counting {
            fails: true,
            ..Counting::new(5)
        });
        let outcome = plan(messages_in_channel(50), 100, &cache, &storage).await;
        assert!(matches!(outcome, Err(Unplanned::Failed(_))), "{outcome:?}");
        assert!(cache.is_empty());
    });
}

/// The stage passes a query without inner joins straight through, plans a join, and reports a refusal by token.
#[test]
fn the_stage_plans_joins_and_reports_refusals() {
    run(async {
        let (commands, inlet) = mpsc::channel(8);
        let (service, mut planned) = mpsc::channel(8);
        let (events, mut told) = mpsc::unbounded_channel();
        let storage = Rc::new(Counting {
            estimate: Some(7),
            ..Counting::new(5)
        });
        spawn_local(serve(inlet, service, events, storage, 100));
        let plain = MultiTableReadQuery::single(node("tickets", Where::And(Vec::new()), 10));
        commands
            .send(Command::Register {
                query: plain.clone(),
                token: 1,
            })
            .await
            .expect("sent");
        let Some(Command::Register { query, token: 1 }) = planned.recv().await else {
            panic!("the plain query passes through");
        };
        assert_eq!(query, plain);
        commands
            .send(Command::Register {
                query: messages_in_channel(50),
                token: 2,
            })
            .await
            .expect("sent");
        let Some(Command::Register { query, token: 2 }) = planned.recv().await else {
            panic!("the join is planned");
        };
        assert_eq!(query.joins[0].driver, Driver::Main, "seven messages drive");
        drop(commands);
        assert!(planned.recv().await.is_none(), "the stage ends with its inlet");
        assert!(told.try_recv().is_err());

        let (commands, inlet) = mpsc::channel(8);
        let (service, _planned) = mpsc::channel(8);
        let (events, mut told) = mpsc::unbounded_channel();
        spawn_local(serve(inlet, service, events, Rc::new(Counting::new(101)), 100));
        commands
            .send(Command::Register {
                query: messages_in_channel(u32::MAX),
                token: 3,
            })
            .await
            .expect("sent");
        let Some(Event::Unplanned {
            token: 3,
            reason,
            lasting: true,
        }) = told.recv().await
        else {
            panic!("the join over the limit is refused");
        };
        assert!(reason.contains("holds more than 100"), "{reason}");
    });
}
