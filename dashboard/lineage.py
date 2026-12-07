"""Model lineage from dbt's manifest.json, rendered as a Graphviz DOT graph.

Reads the manifest that every dbt build writes to dbt/target/. Pure functions, so they are
unit-tested without Streamlit.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

KINDS = ("source", "seed", "model", "snapshot", "exposure")
LAYER_COLOURS = {
    "source": "#d0d7de",
    "seed": "#d0d7de",
    "staging": "#ddf4ff",
    "intermediate": "#fff8c5",
    "marts": "#dafbe1",
    "snapshots": "#fbefff",
}


@dataclass
class Lineage:
    nodes: dict[str, dict] = field(default_factory=dict)  # unique_id -> {name, kind, layer}
    edges: set[tuple[str, str]] = field(default_factory=set)  # (parent, child)

    def upstream(self, node: str) -> set[str]:
        """Every node that `node` depends on, directly or indirectly."""
        return self._walk(node, {(child, parent) for parent, child in self.edges})

    def downstream(self, node: str) -> set[str]:
        """Every node that depends on `node`, directly or indirectly."""
        return self._walk(node, self.edges)

    @staticmethod
    def _walk(start: str, edges: set[tuple[str, str]]) -> set[str]:
        seen: set[str] = set()
        todo = [start]
        while todo:
            current = todo.pop()
            for src, dst in edges:
                if src == current and dst not in seen:
                    seen.add(dst)
                    todo.append(dst)
        return seen

    def subgraph(self, focus: str | None) -> Lineage:
        if focus is None:
            return self
        keep = {focus} | self.upstream(focus) | self.downstream(focus)
        return Lineage(
            nodes={k: v for k, v in self.nodes.items() if k in keep},
            edges={(a, b) for a, b in self.edges if a in keep and b in keep},
        )


def load_manifest(path: Path) -> dict:
    return json.loads(path.read_text())


def build_lineage(manifest: dict) -> Lineage:
    lineage = Lineage()
    for uid, src in manifest.get("sources", {}).items():
        lineage.nodes[uid] = {
            "name": f"{src['source_name']}.{src['name']}",
            "kind": "source",
            "layer": "source",
        }
    for uid, node in manifest.get("nodes", {}).items():
        kind = node["resource_type"]
        if kind not in KINDS:
            continue  # tests, analyses, operations
        layer = "seed" if kind == "seed" else node.get("config", {}).get("schema") or kind
        lineage.nodes[uid] = {"name": node["name"], "kind": kind, "layer": layer}
    for uid in list(lineage.nodes):
        node = manifest.get("nodes", {}).get(uid)
        for parent in (node or {}).get("depends_on", {}).get("nodes", []):
            if parent in lineage.nodes:
                lineage.edges.add((parent, uid))
    return lineage


def to_dot(lineage: Lineage, focus: str | None = None) -> str:
    lines = [
        "digraph lineage {",
        "  rankdir=LR;",
        '  node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=10];',
    ]
    for uid, info in sorted(lineage.nodes.items()):
        colour = LAYER_COLOURS.get(info["layer"], "#ffffff")
        width = ", penwidth=2.5" if uid == focus else ""
        lines.append(f'  "{uid}" [label="{info["name"]}", fillcolor="{colour}"{width}];')
    for parent, child in sorted(lineage.edges):
        lines.append(f'  "{parent}" -> "{child}";')
    lines.append("}")
    return "\n".join(lines)
