//! Separate history files between the previous release and this build, with the
//! split on in both (<https://github.com/nanobpm/nano-bpm/issues/5141>).
//!
//! v0.31.0 did not keep the rowids of the message correlations it moved, so
//! neither build may open a history file with correlations of the other. That
//! must end in a refusal that changes nothing, never in a search that misses
//! rows.
//!
//! `scripts/upgrade-harness.sh history-split-run` provides the release's binary.

use super::*;

const SPLIT_BY_4: &[(&str, &str)] = &[SPLIT, ("NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES", "4")];

/// Ends as soon as it is started.
const SHORT: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" targetNamespace="t">
  <process id="short" isExecutable="true">
    <startEvent id="s"/><sequenceFlow id="f" sourceRef="s" targetRef="e"/><endEvent id="e"/>
  </process>
  <bpmndi:BPMNDiagram><bpmndi:BPMNPlane bpmnElement="short">
    <bpmndi:BPMNShape bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNShape bpmnElement="e"><dc:Bounds x="200" y="100" width="36" height="36"/></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge bpmnElement="f"><di:waypoint x="136" y="118"/><di:waypoint x="200" y="118"/></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</definitions>"#;

fn old_bin() -> PathBuf {
    std::env::var_os("NANO_UPGRADE_OLD_BIN")
        .expect("NANO_UPGRADE_OLD_BIN must name the server binary of the previous release")
        .into()
}

/// A server of the build `bin` whose output goes to `log`.
fn start(bin: &Path, data: &Path, log: &Path, port: u16, env: &[(&str, &str)]) -> Server {
    let file = std::fs::File::create(log).unwrap();
    let mut command = common::server_command_for(bin);
    command
        .env("RUST_LOG", "info")
        .stdout(file.try_clone().unwrap())
        .stderr(file);
    Server::start(command, data, port, env)
}

/// [`start`], until the server answers searches.
fn boot(bin: &Path, data: &Path, log: &Path, port: u16, env: &[(&str, &str)]) -> Server {
    let server = start(bin, data, log, port, env);
    wait("the server answers searches", || {
        if let Some(status) = server.guard.exited() {
            let log = std::fs::read_to_string(log).unwrap();
            panic!("{} exited with {status}:\n{log}", bin.display());
        }
        let path = "/v2/process-instances/search";
        matches!(
            request(port, "POST", path, "application/json", "{}"),
            Some((200, _))
        )
    });
    server
}

/// The build `bin` must refuse to start on `data`, say `why`, and leave every
/// file and every row as it is.
fn assert_refused(bin: &Path, data: &Path, log: &Path, port: u16, why: &str) {
    let before = contents(data);
    assert!(!history_files(data).is_empty());
    let server = start(bin, data, log, port, SPLIT_BY_4);
    let mut status = None;
    wait("the server refuses to start", || {
        status = server.guard.exited();
        status.is_some()
    });
    drop(server);
    let log = std::fs::read_to_string(log).unwrap();
    assert!(!status.unwrap().success(), "{log}");
    assert!(log.contains(why), "refused for another reason:\n{log}");
    let after = contents(data);
    let changed: Vec<_> = before
        .iter()
        .filter(|(name, content)| after.get(*name) != Some(content))
        .map(|(name, _)| name)
        .collect();
    assert!(changed.is_empty(), "changed or deleted: {changed:?}\n{log}");
}

/// Every file below `dir` with its content, and of a database every table with
/// its rows and their rowids: opening one may move rows from its WAL to its
/// main file. Left out are the stamps of the read model's schema: a build
/// brings that schema up to date, by additions only, before it looks at the
/// history files.
fn contents(dir: &Path) -> BTreeMap<(PathBuf, String), Vec<u8>> {
    let mut out = BTreeMap::new();
    for path in files(dir, |n| !n.ends_with("-wal") && !n.ends_with("-shm")) {
        if path.is_dir() {
            out.extend(contents(&path));
        } else if path.extension().is_some_and(|e| e == "sqlite") {
            for (table, rows) in tables(&path) {
                out.insert((path.clone(), table), rows);
            }
        } else {
            let content = std::fs::read(&path).unwrap();
            out.insert((path, String::new()), content);
        }
    }
    out
}

fn tables(database: &Path) -> Vec<(String, Vec<u8>)> {
    let conn = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut names = conn
        .prepare(
            "SELECT m.name, l.wr FROM sqlite_master m
             JOIN pragma_table_list l ON l.schema = 'main' AND l.name = m.name
             WHERE m.type = 'table'",
        )
        .unwrap();
    let names = names
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))
        .unwrap();
    names
        .map(|table| {
            let (name, without_rowid) = table.unwrap();
            let rowid = if without_rowid { "" } else { "rowid, " };
            let but = match name.as_str() {
                "meta" => " WHERE k NOT IN ('schema_version', 'schema_fingerprint')",
                _ => "",
            };
            let sql = format!("SELECT {rowid}* FROM \"{name}\"{but}");
            let mut stmt = conn.prepare(&sql).unwrap();
            let columns = stmt.column_count();
            let mut rows = stmt.query([]).unwrap();
            let mut out = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                for i in 0..columns {
                    write!(out, "{:?}|", row.get_ref(i).unwrap()).unwrap();
                }
                out.push(b'\n');
            }
            (name, out)
        })
        .collect()
}

/// Of every kind of table: a rowid is part of a row, though `SELECT *` leaves
/// it out unless a column stands for it.
#[test]
fn a_changed_rowid_is_a_changed_row() {
    let scratch = Scratch::new();
    let database = scratch.0.join("a.sqlite");
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "CREATE TABLE hidden (a, b, PRIMARY KEY (a, b));
         CREATE TABLE named (id INTEGER PRIMARY KEY, a);
         CREATE TABLE without (a PRIMARY KEY) WITHOUT ROWID;
         INSERT INTO hidden VALUES (1, 2);
         INSERT INTO named VALUES (1, 2);
         INSERT INTO without VALUES (1);",
    )
    .unwrap();
    let before = contents(&scratch.0);
    assert_eq!(before.len(), 3);
    assert!(before.values().all(|rows| !rows.is_empty()));
    assert_eq!(before, contents(&scratch.0));
    for (table, column) in [("hidden", "rowid"), ("named", "rowid"), ("without", "a")] {
        let of_table = (database.clone(), table.to_owned());
        let rows = contents(&scratch.0)[&of_table].clone();
        conn.execute(&format!("UPDATE {table} SET {column} = 7"), [])
            .unwrap();
        assert_ne!(rows, contents(&scratch.0)[&of_table], "{table}");
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for path in files(from, |_| true) {
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

fn await_moved(data: &Path, done: &BTreeSet<u64>, open: &BTreeSet<u64>) {
    let (done, open): (Vec<_>, Vec<_>) = (
        done.iter().copied().collect(),
        open.iter().copied().collect(),
    );
    wait("every ended instance has moved", || {
        in_hot(data) == open && moved(data) == done
    });
}

/// The message correlations in the history files.
fn moved_correlations(data: &Path) -> usize {
    let sql = "SELECT message_key FROM correlated_message_subscriptions";
    column(&history_files(data), sql).len()
}

/// The history files that name their segment as v0.31.0 does.
fn named_as_before(data: &Path) -> usize {
    let sql = "SELECT v FROM split_meta WHERE k = 'segment'";
    column(&history_files(data), sql).len()
}

fn replaced(text: &str, from: &str, to: &str) -> String {
    assert_eq!(text.matches(from).count(), 1, "{from}");
    text.replace(from, to)
}

/// The release moved only instances without message correlations: this build
/// takes its history files over, and searches find all that is in them.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh history-split-run)"]
fn cross_release_history_files_without_correlations_are_searched() {
    let (old, new) = (old_bin(), common::server_bin());
    let scratch = Scratch::new();
    let (data, unsplit) = (scratch.0.join("data"), scratch.0.join("unsplit"));
    let log = scratch.0.join("server.log");
    let [port] = ports::reserve_node_ports::<1>();

    let server = boot(&old, &data, &log, port, &[]);
    // [`EVERYTHING`] ends without its message.
    let (start, end) = (
        "<intermediateCatchEvent id=\"c\">",
        "</intermediateCatchEvent>",
    );
    let catch = EVERYTHING.find(start).unwrap()..EVERYTHING.find(end).unwrap() + end.len();
    let mut process = EVERYTHING.to_owned();
    process.replace_range(catch, r#"<intermediateThrowEvent id="c"/>"#);
    server.deploy("everything.bpmn", &process);
    server.deploy("greeting.dmn", GREETING);
    // The one instance with a correlation waits after it, and does not move.
    let held = r#"<serviceTask id="e"><extensionElements><zeebe:taskDefinition type="held"/></extensionElements></serviceTask>"#;
    let held = replaced(CATCH, r#"<endEvent id="e"/>"#, held);
    server.deploy("wait.bpmn", &held);
    server.deploy("short.bpmn", SHORT);
    // One batch takes 200 instances, so the last ones get a second file.
    let mut done = BTreeSet::new();
    for n in 0..5 {
        done.insert(drive(&server, &format!("first{n}"), 2));
        done.insert(drive(&server, &format!("first{n}i"), 2));
    }
    done.extend((0..200).map(|_| server.create("short", "{}")));
    for n in 0..5 {
        done.insert(drive(&server, &format!("last{n}"), 2));
        done.insert(drive(&server, &format!("last{n}i"), 2));
    }
    let mut open: BTreeSet<u64> = [1, 0]
        .into_iter()
        .map(|stage| drive(&server, &format!("open{stage}"), stage))
        .collect();
    open.insert(server.create("wait", r#"{"order":"held"}"#));
    server.post(
        "/v2/messages/publication",
        r#"{"name":"paid","correlationKey":"held","timeToLive":60000}"#,
    );
    wait("the message is correlated", || {
        let path = "/v2/correlated-message-subscriptions/search";
        server.all(path, &json!({})).len() == 1
    });
    await_ended(&server, done.len());
    drop(server);

    // What this build answers when nothing has moved.
    copy_dir(&data, &unsplit);
    let server = boot(&new, &unsplit, &log, port, &[]);
    let expected = settled_answers(&server);
    drop(server);

    let server = boot(&old, &data, &log, port, SPLIT_BY_4);
    await_moved(&data, &done, &open);
    drop(server);
    assert_eq!(moved_correlations(&data), 0);
    let count = history_files(&data).len();
    assert!(count >= 2, "one file for all");
    assert_eq!(named_as_before(&data), count, "not the release under test");

    let server = boot(&new, &data, &log, port, SPLIT_BY_4);
    assert_same(&expected, &answers(&server), "after the upgrade");
    drop(server);
    await_moved(&data, &done, &open);
    assert_eq!(history_files(&data).len(), count);
}

/// The release moved message correlations: this build refuses to start, and the
/// release can go on.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh history-split-run)"]
fn cross_release_history_files_with_correlations_are_refused_after_an_upgrade() {
    let (old, new) = (old_bin(), common::server_bin());
    let scratch = Scratch::new();
    let (data, log) = (scratch.0.join("data"), scratch.0.join("server.log"));
    let [port] = ports::reserve_node_ports::<1>();

    let server = boot(&old, &data, &log, port, SPLIT_BY_4);
    server.deploy("wait.bpmn", CATCH);
    let mut done = BTreeSet::new();
    for n in 0..6 {
        done.insert(server.create("wait", &format!(r#"{{"order":"o{n}"}}"#)));
        server.post(
            "/v2/messages/publication",
            &format!(r#"{{"name":"paid","correlationKey":"o{n}","timeToLive":60000}}"#),
        );
    }
    let settled = || {
        await_moved(&data, &done, &BTreeSet::new());
        wait("every correlation has moved", || {
            moved_correlations(&data) == done.len()
        });
    };
    settled();
    drop(server);
    let count = history_files(&data).len();
    assert_eq!(named_as_before(&data), count, "not the release under test");

    let why = "holds message correlations an earlier build wrote without their order";
    assert_refused(&new, &data, &log, port, why);

    let server = boot(&old, &data, &log, port, SPLIT_BY_4);
    settled();
    drop(server);
}

/// This build moved message correlations: the release refuses to start, and
/// this build then goes on with the same answers.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh history-split-run)"]
fn cross_release_history_files_with_correlations_are_refused_after_a_downgrade() {
    let (old, new) = (old_bin(), common::server_bin());
    let scratch = Scratch::new();
    let (data, log) = (scratch.0.join("data"), scratch.0.join("server.log"));
    let [port] = ports::reserve_node_ports::<1>();

    let server = boot(&new, &data, &log, port, SPLIT_BY_4);
    let (done, open) = fill(&server);
    await_moved(&data, &done, &open);
    wait("a correlation has moved", || moved_correlations(&data) > 0);
    let expected = settled_answers(&server);
    drop(server);

    assert_refused(&old, &data, &log, port, "it is segment 0");

    let server = boot(&new, &data, &log, port, SPLIT_BY_4);
    assert_same(&expected, &answers(&server), "after the refused downgrade");
}
