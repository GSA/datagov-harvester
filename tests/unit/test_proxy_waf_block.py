import json
from pathlib import Path

PROXY = Path("proxy")


def test_waf_block_uses_uri_error_page_so_posts_get_429():
    config = (PROXY / "nginx-malicious.conf").read_text()

    assert "error_page 429 $waf_block_page;" in config
    assert "@malicious" not in config


def test_block_page_is_exempt_from_the_block_it_serves():
    maps = (PROXY / "nginx-maps.conf").read_text()

    assert 'map "$http_x_amzn_waf_detection:$uri" $waf_block {' in maps
    assert "volatile;" in maps
    assert '"~^[^:]*:/malicious\\.(html|json)$"  0;' in maps


def test_api_paths_get_json_block_page():
    maps = (PROXY / "nginx-maps.conf").read_text()

    assert "~^/api/  /malicious.json;" in maps
    body = json.loads((PROXY / "public" / "malicious.json").read_text())
    assert isinstance(body["error"], str)


def test_block_does_not_reveal_the_rate_limit_window():
    config = (PROXY / "nginx-malicious.conf").read_text()

    assert "Retry-After" not in config


def test_access_log_has_fields_logstack_needs_for_429s():
    config = (PROXY / "nginx.conf").read_text()

    for field in (
        '"$http_x_amzn_waf_detection"',
        'host:"$host"',
        'x_forwarded_for:"$http_x_forwarded_for"',
        'user_agent:"$http_user_agent"',
        'vcap_request_id:"$http_x_vcap_request_id"',
    ):
        assert field in config


def block_page_location(name):
    config = (PROXY / "nginx-malicious.conf").read_text()
    start = config.index(f"location = /{name} {{")
    return config[start : config.index("}", start)]


def test_validate_api_block_gets_the_validators_cors_origin():
    maps = (PROXY / "nginx-maps.conf").read_text()

    assert "map $request_uri $validate_cors_origin {" in maps
    assert '"~^/api(/v1)?/validate(/document)?(\\?|$)"   "*";' in maps
    assert (
        "add_header Access-Control-Allow-Origin $validate_cors_origin always;"
        in block_page_location("malicious.json")
    )


def test_other_blocks_get_no_cors_origin():
    maps = (PROXY / "nginx-maps.conf").read_text()
    cors_map = maps[maps.index("$validate_cors_origin {") :]

    assert 'default                                     "";' in cors_map
    assert "Access-Control" not in block_page_location("malicious.html")


def test_json_block_page_keeps_hsts():
    assert (
        'add_header Strict-Transport-Security "max-age=31536000; '
        'includeSubDomains; preload" always;' in block_page_location("malicious.json")
    )


def location_in(filename, header):
    config = (PROXY / filename).read_text()
    start = config.index(header)
    return config[start : config.index("}", start)]


def test_proxy_error_pages_get_the_validators_cors_origin():
    for location in (
        location_in("nginx-common.conf", "location = /500.html {"),
        location_in("nginx-maintenance.conf", "location @maintenance {"),
    ):
        assert (
            "add_header Access-Control-Allow-Origin $validate_cors_origin always;"
            in location
        )
        assert (
            'add_header Strict-Transport-Security "max-age=31536000; '
            'includeSubDomains; preload" always;' in location
        )


def test_other_error_pages_get_no_cors_origin():
    assert "Access-Control" not in location_in(
        "nginx-common.conf", "location = /403.html {"
    )


def test_maintenance_page_answers_posts_with_503_not_405():
    config = (PROXY / "nginx-maintenance.conf").read_text()

    assert config.index("recursive_error_pages on;") < config.index(
        "error_page 503 @maintenance;"
    )
    assert "error_page 405 =503 $uri;" in location_in(
        "nginx-maintenance.conf", "location @maintenance {"
    )
