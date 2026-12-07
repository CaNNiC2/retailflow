from dashboard.lineage import build_lineage, to_dot

MANIFEST = {
    "sources": {
        "source.rf.raw.sales": {"source_name": "raw", "name": "sales"},
    },
    "nodes": {
        "model.rf.stg_sales": {
            "name": "stg_sales",
            "resource_type": "model",
            "config": {"schema": "staging"},
            "depends_on": {"nodes": ["source.rf.raw.sales"]},
        },
        "model.rf.fct_sales": {
            "name": "fct_sales",
            "resource_type": "model",
            "config": {"schema": "marts"},
            "depends_on": {"nodes": ["model.rf.stg_sales", "macro.rf.money"]},
        },
        "model.rf.mart_daily": {
            "name": "mart_daily",
            "resource_type": "model",
            "config": {"schema": "marts"},
            "depends_on": {"nodes": ["model.rf.fct_sales"]},
        },
        "model.rf.unrelated": {
            "name": "unrelated",
            "resource_type": "model",
            "config": {"schema": "marts"},
            "depends_on": {"nodes": []},
        },
        "test.rf.not_null_fct": {
            "name": "not_null_fct",
            "resource_type": "test",
            "config": {},
            "depends_on": {"nodes": ["model.rf.fct_sales"]},
        },
    },
}


def test_lineage_keeps_data_nodes_and_their_edges_only():
    lineage = build_lineage(MANIFEST)
    assert "test.rf.not_null_fct" not in lineage.nodes
    assert lineage.nodes["source.rf.raw.sales"]["name"] == "raw.sales"
    assert lineage.edges == {
        ("source.rf.raw.sales", "model.rf.stg_sales"),
        ("model.rf.stg_sales", "model.rf.fct_sales"),
        ("model.rf.fct_sales", "model.rf.mart_daily"),
    }


def test_focus_keeps_the_full_upstream_and_downstream_chain():
    lineage = build_lineage(MANIFEST)
    assert lineage.upstream("model.rf.fct_sales") == {"model.rf.stg_sales", "source.rf.raw.sales"}
    assert lineage.downstream("model.rf.fct_sales") == {"model.rf.mart_daily"}
    sub = lineage.subgraph("model.rf.fct_sales")
    assert "model.rf.unrelated" not in sub.nodes
    assert len(sub.nodes) == 4


def test_dot_output_names_every_node_and_edge():
    dot = to_dot(build_lineage(MANIFEST), focus="model.rf.fct_sales")
    assert dot.startswith("digraph lineage {") and dot.endswith("}")
    assert '"model.rf.stg_sales" -> "model.rf.fct_sales";' in dot
    assert 'label="fct_sales"' in dot and "penwidth" in dot
