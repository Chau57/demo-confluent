from __future__ import annotations

from pathlib import Path

from scripts import generate_lineage as lineage

ROOT = Path(__file__).resolve().parents[1]


def test_committed_lineage_doc_is_current() -> None:
    assert (ROOT / "docs/data-lineage.md").read_text(encoding="utf-8") == lineage.render(lineage.build()), (
        "docs/data-lineage.md is stale; run: python scripts/generate_lineage.py"
    )


def test_every_cdc_topic_is_sunk_and_has_a_source_table() -> None:
    g = lineage.build()
    cdc = {n.name for n in g.nodes.values() if n.kind == "topic" and n.name.startswith("retailsync.cdc.")}
    assert len(cdc) == 11
    assert {t.name for _, t in g.table_to_topic} == cdc
    sunk = {s.name for s, d, _ in g.edges if s.kind == "topic" and d.kind == "connector" and "-jdbc-sink-" in d.name}
    assert sunk == cdc


def test_source_table_to_endpoint_trace_is_per_table_not_all_to_all() -> None:
    pairs = set(lineage.end_to_end(lineage.build()))
    assert pairs == {
        ("inventory_balances", "GET /api/inventory/availability"),
        ("inventory_balances", "GET /api/inventory/alerts"),
        ("products", "GET /api/inventory/availability"),
        ("products", "GET /api/inventory/alerts"),
        ("sales_orders", "GET /api/customers/{customer_id}/loyalty"),
        ("sales_returns", "GET /api/customers/{customer_id}/loyalty"),
    }


def test_flink_jobs_resolve_views_to_their_cdc_topics() -> None:
    expected = {"retailsync.cdc.sales_orders", "retailsync.cdc.sales_returns"}
    for profile, job in (("local", "Flink 03_customer_loyalty"),
                         ("cloud", "Flink Cloud retailsync-customer-loyalty")):
        g = lineage.build(profile=profile)
        assert {s.name for s, d, _ in g.edges if d.name == job} == expected, profile


def test_cloud_and_local_profiles_have_the_same_topic_flow() -> None:
    def topic_flow(profile: str) -> set[tuple[str, str]]:
        g = lineage.build(profile=profile)
        jobs = {n.key: n for n in g.nodes.values() if n.kind == "job"}
        into = {d.key: set() for d in jobs.values()}
        out = {s.key: set() for s in jobs.values()}
        for s, d, _ in g.edges:
            if d.key in into:
                into[d.key].add(s.name)
            if s.key in out:
                out[s.key].add(d.name)
        return {(i, o) for k in jobs for i in into[k] for o in out[k]}

    assert topic_flow("cloud") == topic_flow("local")
    assert len(topic_flow("cloud")) == 9


def test_lineage_has_no_dangling_topics() -> None:
    # replenishment.requests is read by the replenishment consumer, which runs outside the
    # connector configs this graph reads. Any other dangling topic is still a failure.
    consumed_by_app = {"Topic `replenishment.requests` is produced but has no consumer in the checked-in configs."}
    assert set(lineage.findings(lineage.build())) - consumed_by_app == set()
