async def test_health_is_served_by_both_replicas(client):
    replicas = []
    for _ in range(20):
        response = await client.get("/health")
        assert response.status_code == 200
        body = response.json()
        assert body["db"] == "ok"
        assert response.headers["X-Replica"] == body["replica"]
        assert response.headers["X-Upstream"]
        replicas.append(body["replica"])
    assert set(replicas) == {"app1", "app2"}
