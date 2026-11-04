"""Generate RetailSync data lineage from the checked-in pipeline definitions.

Nothing is hand-drawn: every edge is derived from
  - confluent/connectors/debezium-*.json        (source tables -> CDC topics, via the reroute SMT;
                                                 reference and transactions connectors)
  - confluent/connectors/*sink*.json            (topics -> target tables)
  - confluent/flink-cloud/NN_*.sql              (Confluent Cloud Flink statements; default profile)
  - confluent/flink/NN_*.sql                    (local Apache Flink jobs; `--profile local`)
  - backend/routers/serving.py + models.py      (serving tables -> API endpoints)
Output is Mermaid plus an edge table in docs/data-lineage.md. This is *declared* lineage (what the
configs say will happen); it is not runtime telemetry and does not prove data flowed.

Usage:
  python scripts/generate_lineage.py            # rewrite docs/data-lineage.md (Cloud Flink profile)
  python scripts/generate_lineage.py --check    # exit 1 if the committed doc is stale
  python scripts/generate_lineage.py --profile local --output /tmp/local-lineage.md
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "docs" / "data-lineage.md"
SOURCE_DB = "Source PostgreSQL"
TARGET_DB = "Replica + serving PostgreSQL"
WRITE_API = "FastAPI write API"


@dataclass(frozen=True)
class Node:
    kind: str  # db | table | topic | connector | job | api
    name: str

    @property
    def key(self) -> str:
        return f"{self.kind}:{self.name}"

    @property
    def mid(self) -> str:
        return re.sub(r"[^A-Za-z0-9]", "_", self.key)


@dataclass
class Graph:
    nodes: dict[str, Node] = field(default_factory=dict)
    edges: list[tuple[Node, Node, str]] = field(default_factory=list)
    # Per-table paths through the shared Debezium connector nodes: (source table, CDC topic).
    table_to_topic: list[tuple[Node, Node]] = field(default_factory=list)

    def node(self, kind: str, name: str) -> Node:
        n = Node(kind, name)
        return self.nodes.setdefault(n.key, n)

    def edge(self, src: Node, dst: Node, label: str) -> None:
        if (src, dst, label) not in self.edges:
            self.edges.append((src, dst, label))


# ── extraction ───────────────────────────────────────────────────────────────

def load_connectors(root: Path) -> list[dict]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted((root / "confluent/connectors").glob("*.json"))]


def add_debezium(g: Graph, cfg: dict) -> None:
    name, c = cfg["name"], cfg["config"]
    conn = g.node("connector", name)
    regex, replacement = c["transforms.reroute.topic.regex"], c["transforms.reroute.topic.replacement"]
    g.edge(g.node("db", SOURCE_DB), conn, "WAL (pgoutput)")
    for qualified in c["table.include.list"].split(","):
        table = qualified.split(".", 1)[1]
        table_node = g.node("table", f"source.{table}")
        g.edge(g.node("db", SOURCE_DB), table_node, "")
        g.edge(table_node, conn, "")
        logical = f"{c['topic.prefix']}.{qualified}"
        match = re.fullmatch(regex, logical)
        if not match:
            raise ValueError(f"reroute regex {regex!r} does not match {logical!r}")
        topic = re.sub(r"\$(\d+)", lambda m: match.group(int(m.group(1))), replacement)
        topic_node = g.node("topic", topic)
        g.edge(conn, topic_node, "Avro envelope")
        g.table_to_topic.append((table_node, topic_node))


def add_sink(g: Graph, cfg: dict) -> None:
    c = cfg["config"]
    conn = g.node("connector", cfg["name"])
    table = g.node("table", f"target.{c['table.name.format']}")
    for topic in c["topics"].split(","):
        g.edge(g.node("topic", topic), conn, c["insert.mode"])
    g.edge(conn, table, "")
    g.edge(table, g.node("db", TARGET_DB), "")


def strip_sql(sql: str) -> list[str]:
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def add_flink(g: Graph, path: Path) -> None:
    job = g.node("job", f"Flink {path.stem}")
    tables: dict[str, str | None] = {}  # flink table -> kafka topic
    views: dict[str, list[str]] = {}
    inserts: list[tuple[str, list[str]]] = []
    for stmt in strip_sql(path.read_text(encoding="utf-8")):
        create = re.match(r"CREATE\s+TABLE\s+(?:IF NOT EXISTS\s+)?(\w+)", stmt, re.I)
        view = re.match(r"CREATE\s+VIEW\s+(?:IF NOT EXISTS\s+)?(\w+)\s+AS", stmt, re.I)
        insert = re.match(r"INSERT\s+INTO\s+(\w+)", stmt, re.I)
        refs = re.findall(r"\b(?:FROM|JOIN)\s+(\w+)", stmt, re.I)
        if create:
            topic = re.search(r"'topic'\s*=\s*'([^']+)'", stmt)
            tables[create.group(1)] = topic.group(1) if topic else None
        elif view:
            views[view.group(1)] = refs
        elif insert:
            inserts.append((insert.group(1), refs))

    def resolve(name: str, seen: frozenset[str] = frozenset()) -> list[str]:
        if name in views and name not in seen:
            return [t for ref in views[name] for t in resolve(ref, seen | {name})]
        topic = tables.get(name)
        return [topic] if topic else []

    for sink, refs in inserts:
        sink_topic = tables.get(sink)
        if not sink_topic:
            raise ValueError(f"{path.name}: sink {sink} has no Kafka topic")
        for ref in refs:
            for topic in resolve(ref):
                g.edge(g.node("topic", topic), job, "")
        g.edge(job, g.node("topic", sink_topic), "")


def add_flink_cloud(g: Graph, path: Path) -> None:
    """Confluent Cloud Flink: tables are named after their topics and referenced in backticks.

    The CDC topics already exist in the catalog, so only output tables are declared. Common table
    expressions are unquoted names and are skipped, which resolves them to the topics they read.
    """
    name = "retailsync-" + path.stem.split("_", 1)[1].replace("_", "-")
    job = g.node("job", f"Flink Cloud {name}")
    for stmt in strip_sql(path.read_text(encoding="utf-8")):
        insert = re.match(r"INSERT\s+INTO\s+`([^`]+)`", stmt, re.I)
        if insert:
            for topic in dict.fromkeys(re.findall(r"\b(?:FROM|JOIN)\s+`([^`]+)`", stmt, re.I)):
                g.edge(g.node("topic", topic), job, "")
            g.edge(job, g.node("topic", insert.group(1)), "")


def model_tables(root: Path) -> dict[str, str]:
    text = (root / "backend/models.py").read_text(encoding="utf-8")
    return {m.group(1): m.group(2) for m in re.finditer(r"class (\w+)\(Base\):\s+__tablename__ = \"(\w+)\"", text)}


def add_api(g: Graph, root: Path) -> None:
    models = model_tables(root)
    src = (root / "backend/routers/serving.py").read_text(encoding="utf-8")
    for block in re.split(r"(?=@router\.get\()", src)[1:]:
        route = re.match(r'@router\.get\("([^"]+)"', block).group(1)
        used = {models[m] for m in re.findall(r"\b(\w+)\b", block) if m in models}
        endpoint = g.node("api", f"GET /api{route}")
        for table in sorted(used):
            g.edge(g.node("table", f"target.{table}"), endpoint, "read")
    g.edge(g.node("api", WRITE_API), g.node("db", SOURCE_DB), "atomic txn")


def build(root: Path = ROOT, profile: str = "cloud") -> Graph:
    g = Graph()
    for cfg in load_connectors(root):
        c = cfg["config"]
        if c["connector.class"].endswith("PostgresConnector"):
            add_debezium(g, cfg)
        elif c["connector.class"].endswith("JdbcSinkConnector"):
            add_sink(g, cfg)
    flink_dir, add_job = (("confluent/flink-cloud", add_flink_cloud) if profile == "cloud"
                          else ("confluent/flink", add_flink))
    for path in sorted((root / flink_dir).glob("[0-9][0-9]_*.sql")):
        add_job(g, path)
    add_api(g, root)
    return g


# ── rendering ────────────────────────────────────────────────────────────────

SHAPES = {"db": ('[("', '")]'), "table": ('["', '"]'), "topic": ('(["', '"])'),
          "connector": ('{{"', '"}}'), "job": ('[/"', '"/]'), "api": ('("', '")')}


def mermaid(g: Graph, kinds_hidden: frozenset[str] = frozenset()) -> str:
    lines = ["flowchart LR"]
    visible = [n for n in g.nodes.values() if n.kind not in kinds_hidden]
    for n in sorted(visible, key=lambda x: x.key):
        open_, close = SHAPES[n.kind]
        label = n.name.replace("source.", "").replace("target.", "")
        lines.append(f"    {n.mid}{open_}{label}{close}")
    for src, dst, label in g.edges:
        if src.kind in kinds_hidden or dst.kind in kinds_hidden:
            continue
        arrow = f' -->|"{label}"| ' if label else " --> "
        lines.append(f"    {src.mid}{arrow}{dst.mid}")
    return "\n".join(lines)


def without_tables(g: Graph) -> Graph:
    """Overview view: source tables fold into the source DB, target tables into the replica DB.

    Folding is presentation only; `end_to_end` traces the unfolded per-table graph.
    """
    out = Graph()
    db = {"source": SOURCE_DB, "target": TARGET_DB}

    def fold(n: Node) -> Node:
        if n.kind == "table":
            return out.node("db", db[n.name.split(".", 1)[0]])
        return out.node(n.kind, n.name)

    for s, d, l in g.edges:
        a, b = fold(s), fold(d)
        if a != b:
            out.edge(a, b, l)
    # Folding turns table hops into unlabeled duplicates of labeled edges (e.g. db -> connector).
    labeled = {(s, d) for s, d, l in out.edges if l}
    out.edges = [(s, d, l) for s, d, l in out.edges if l or (s, d) not in labeled]
    return out


def group_of(n: Node) -> tuple[str, str]:
    """Collapse same-role nodes so the overview stays readable; the edge table keeps full detail."""
    if n.kind == "topic" and n.name.startswith("retailsync.cdc."):
        return n.kind, "retailsync.cdc.* (CDC topics)"
    if n.kind == "connector" and "-jdbc-sink-" in n.name:
        return n.kind, "JDBC replica sinks"
    if n.kind == "api" and n.name.startswith("GET "):
        return n.kind, "Derived-read endpoints (serving.py)"
    return n.kind, n.name


def compact(g: Graph) -> Graph:
    o = Graph()
    for s, d, l in g.edges:
        a, b = o.node(*group_of(s)), o.node(*group_of(d))
        if a != b:
            o.edge(a, b, l)
    return o


def end_to_end(g: Graph) -> list[tuple[str, str]]:
    """Every (source table, API endpoint) pair reachable through the pipeline.

    A Debezium connector node covers many tables, so a naive walk through it would claim every
    table reaches every endpoint. Each source table instead starts at its own CDC topic, so only
    real consumers of that topic are followed.
    """
    succ: dict[str, list[str]] = {}
    for s, d, _ in g.edges:
        if s.kind != "db":
            succ.setdefault(s.key, []).append(d.key)
    results = []
    for table, topic in g.table_to_topic:
        stack, seen = [topic.key], set()
        while stack:
            cur = stack.pop()
            if cur not in seen:
                seen.add(cur)
                stack.extend(succ.get(cur, []))
        results += [(table.name.removeprefix("source."), g.nodes[k].name) for k in seen if g.nodes[k].kind == "api"]
    return sorted(results)


def findings(g: Graph) -> list[str]:
    produced = {d.key for s, d, _ in g.edges if d.kind == "topic"}
    consumed = {s.key for s, d, _ in g.edges if s.kind == "topic"}
    notes = []
    for key in sorted(produced - consumed):
        notes.append(f"Topic `{g.nodes[key].name}` is produced but has no consumer in the checked-in configs.")
    for key in sorted(consumed - produced):
        notes.append(f"Topic `{g.nodes[key].name}` is consumed but nothing in the checked-in configs produces it.")
    return notes


def render(g: Graph, profile: str = "cloud") -> str:
    flow = compact(without_tables(g))
    flink = ("Confluent Cloud Flink statements (`confluent/flink-cloud/`)" if profile == "cloud"
             else "local Apache Flink jobs (`confluent/flink/`)")

    out = ["# RetailSync data lineage", "",
           "> Generated by `python scripts/generate_lineage.py` from the connector configs, Flink SQL, and",
           "> backend routers. Do not edit by hand; `--check` fails when this file is stale.",
           "> This is **declared** lineage (what the configs say will happen). It is not runtime telemetry",
           "> and does not show that records actually flowed; use `scripts/demo.sh run` evidence for that.",
           f"> Flink stage: {flink}. Both profiles read and write the same topics.",
           "", "## Pipeline overview", "", "```mermaid", mermaid(flow), "```", "",
           "## Table-level detail", "", "```mermaid", mermaid(g), "```", "",
           "## Source table to API endpoint", "", "| Source table | Reaches API endpoint |", "|---|---|"]
    out += [f"| `{t}` | `{a}` |" for t, a in end_to_end(g)]
    out += ["", "## Edges", "", "| From | To | Detail |", "|---|---|---|"]
    out += [f"| {s.kind}: `{s.name}` | {d.kind}: `{d.name}` | {l} |" for s, d, l in sorted(g.edges, key=lambda e: (e[0].key, e[1].key, e[2]))]
    notes = findings(g)
    out += ["", "## Findings", ""] + ([f"- {n}" for n in notes] or ["- No dangling topics."]) + [""]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="fail if docs/data-lineage.md is out of date")
    parser.add_argument("--output", default=str(OUTPUT))
    parser.add_argument("--profile", choices=["cloud", "local"], default="cloud",
                        help="which Flink SQL to read (default: cloud)")
    args = parser.parse_args(argv)
    text = render(build(profile=args.profile), args.profile)
    out = Path(args.output)
    if args.check:
        current = out.read_text(encoding="utf-8") if out.exists() else ""
        if current != text:
            print(f"{out} is stale; run: python scripts/generate_lineage.py", file=sys.stderr)
            return 1
        print(f"{out} is up to date")
        return 0
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8", newline="\n")
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
