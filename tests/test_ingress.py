from cobox.core.ingress import with_ingress_urls


def test_per_host_ingress_and_raw_adapter_address_are_preserved(managed):
    deployment = managed()
    assert deployment.ingress_url == "http://sample.test:8088"
    assert deployment.shared_ingress_url == "http://127.0.0.1:8088"
    assert (
        with_ingress_urls({"deployments": [deployment.as_dict()]})["deployments"][0]["ingress_url"]
        == deployment.ingress_url
    )


def test_old_daemon_uses_recorded_base_url():
    assert (
        with_ingress_urls({"instance": "sample", "base_url": "https://recorded.example"})[
            "ingress_url"
        ]
        == "https://recorded.example"
    )
