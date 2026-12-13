use super::*;

fn sandboxd(node: &str, memory_mib: u64, used_mib: u64) -> Inventory {
    Inventory {
        node: node.into(),
        memory_mib,
        used_mib,
        cpu_millis: 16000,
        ..Default::default()
    }
}

fn size(memory_mib: u64, cpu_millis: u64) -> Size {
    Size {
        memory_mib,
        cpu_millis,
    }
}

#[test]
fn a_sandboxd_without_cpu_for_a_vms_request_gets_no_vm() {
    let reserved = |reserved_cpu_millis| Inventory {
        reserved_cpu_millis,
        ..sandboxd("node-a", 1000, 0)
    };
    let daemons = HashMap::from([
        ("a:7200".to_owned(), reserved(15800)),
        ("b:7200".to_owned(), reserved(15750)),
    ]);
    assert_eq!(order(&daemons, None, size(384, 250)), ["b:7200"]);
}

#[test]
fn a_draining_or_disk_short_sandboxd_gets_no_vm() {
    let draining = Inventory {
        draining: true,
        ..sandboxd("node-a", 1000, 0)
    };
    let disk_short = Inventory {
        disk_short: true,
        ..sandboxd("node-b", 1000, 0)
    };
    let daemons = HashMap::from([
        ("a:7200".to_owned(), draining),
        ("b:7200".to_owned(), disk_short),
        ("c:7200".to_owned(), sandboxd("node-c", 1000, 900)),
    ]);
    assert_eq!(order(&daemons, Some("node-a"), size(100, 0)), ["c:7200"]);
}

#[test]
fn the_actors_last_node_comes_first_when_it_has_room() {
    let daemons = HashMap::from([
        ("a:7200".to_owned(), sandboxd("node-a", 1000, 900)),
        ("b:7200".to_owned(), sandboxd("node-b", 1000, 0)),
    ]);
    assert_eq!(
        order(&daemons, Some("node-a"), size(100, 0)),
        ["a:7200", "b:7200"]
    );
}

#[test]
fn full_daemons_are_skipped_and_the_emptiest_leads() {
    let daemons = HashMap::from([
        ("a:7200".to_owned(), sandboxd("node-a", 1000, 950)),
        ("b:7200".to_owned(), sandboxd("node-b", 1000, 500)),
        ("c:7200".to_owned(), sandboxd("node-c", 1000, 100)),
    ]);
    assert_eq!(
        order(&daemons, Some("node-a"), size(384, 0)),
        ["c:7200", "b:7200"]
    );
}

fn vm(sandboxd: &str, name: &str) -> SpareHandle {
    SpareHandle {
        node: String::new(),
        name: name.into(),
        resource_id: format!("{sandboxd}/{name}"),
        route: String::new(),
        canonical_region: String::new(),
        control_route: String::new(),
        control_token: String::new(),
    }
}

#[test]
fn only_a_vm_missing_from_its_daemons_inventory_stopped() -> Result<()> {
    let spares = [
        vm("a:7200", "do-actor-live"),
        vm("a:7200", "do-actor-dead"),
        vm("gone:7200", "do-actor-unknown"),
    ];
    let running = HashMap::from([(
        "a:7200",
        Arc::new(HashSet::from(["do-actor-live".to_owned()])),
    )]);
    assert_eq!(stopped(&spares, &running)?, ["a:7200/do-actor-dead"]);
    Ok(())
}

#[test]
fn an_unanswered_vm_stopped_only_with_its_node_or_a_newer_sandboxd() {
    let sandboxd = "10.0.0.1:7200";
    assert!(vms_stopped(sandboxd, 7200, &[]));
    assert!(vms_stopped(sandboxd, 7200, &[Some("10.0.0.9".into())]));
    assert!(!vms_stopped(sandboxd, 7200, &[Some("10.0.0.1".into())]));
    assert!(!vms_stopped(sandboxd, 7200, &[None]));
}
