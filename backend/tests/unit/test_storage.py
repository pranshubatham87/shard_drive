import pytest
from app.services.storage import compute_hash, select_nodes_for_chunk


def test_compute_hash_deterministic():
    data = b"hello world"
    h1 = compute_hash(data)
    h2 = compute_hash(data)
    assert h1 == h2
    assert len(h1) == 64  # SHA-256 hex


def test_compute_hash_unique():
    h1 = compute_hash(b"chunk-a")
    h2 = compute_hash(b"chunk-b")
    assert h1 != h2


def test_select_nodes_returns_correct_count():
    nodes = ["node1", "node2", "node3"]
    selected = select_nodes_for_chunk(nodes, "abc123", 2)
    assert len(selected) == 2
    assert all(n in nodes for n in selected)


def test_select_nodes_deterministic():
    nodes = ["node1", "node2", "node3"]
    s1 = select_nodes_for_chunk(nodes, "abc123", 2)
    s2 = select_nodes_for_chunk(nodes, "abc123", 2)
    assert s1 == s2


def test_select_nodes_distribution():
    import hashlib
    nodes = ["node1", "node2", "node3"]
    hashes = [hashlib.sha256(f"item{i}".encode()).hexdigest() for i in range(100)]
    counts = {n: 0 for n in nodes}
    for h in hashes:
        selected = select_nodes_for_chunk(nodes, h, 1)
        counts[selected[0]] += 1
    # Each node should get roughly 33% — allow generous tolerance
    for n, c in counts.items():
        assert 20 <= c <= 50, f"Node {n} has unbalanced distribution: {c}"
