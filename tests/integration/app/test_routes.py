import json
import logging
import re
import uuid
from collections import Counter
from unittest.mock import Mock, patch

import pytest
from flask import Response

from app.constants import SLUG_ERROR_MESSAGE
from app.deps import UnsafeTemplateEnvError, render_block
from app.paginate import Pagination
from harvester.harvest import HarvestSource

# ruff: noqa: F401

LOCATION_ENUMS = {
    "LOGIN": "/login",
    "NONE": None,
}


class TestDynamicRouteTable:
    """
    NOTE: Making these explicit opt-in/whitelisted so they
    fail automatically on the addition of any new routes
    """

    def test_all_routes(
        self,
        client,
        interface_with_fixture_json,
        organization_data,
        source_data_dcatus,
        job_data_dcatus,
        record_data_dcatus,
        record_error_data,
        dataset_data,
    ):
        # dont test flask internal, auth, or the versionless redirect routes
        whitelisted_routes = [
            "static",
            "main.login",
            "main.login_oidc",
            "main.logout",
            "main.callback",
            "api_latest_redirect",
        ]
        # provide a special assertions regex map for routes which do something special
        special_assertion_map = {
            r"(main\.index)": {
                "(GET|HEAD)": {
                    "status_code": 302,
                    "location": "/organization_list/",
                },
            },
            r"((main|api|api_v1)\.(add|edit|cancel|update|delete|trigger|unarchive)_(organization|harvest_source|harvest_job|harvest_record))": {
                "(POST|HEAD|PUT|DELETE)": {
                    "status_code": 302,
                    "location": LOCATION_ENUMS["LOGIN"],
                }
            },
        }
        # provide a simple map for MOST other routes
        default_assertion_map = {
            "GET": {"200": LOCATION_ENUMS["NONE"], "302": LOCATION_ENUMS["LOGIN"]},
            "POST": {"302": "<cleaned_route_rule>"},
            "OPTIONS": {"200": LOCATION_ENUMS["NONE"]},
            "HEAD": {"200": LOCATION_ENUMS["NONE"]},
        }
        for route in client.application.url_map.iter_rules():
            if route.endpoint in whitelisted_routes:
                continue
            # replace arg values with real data
            # Route rules can include either "<name>" or "<converter:name>".
            # Example: "<org_id>" and "<string:org_identifier>".
            # Use regex replacements so both forms are covered.
            replacements = [
                (r"<(?:[^:>]+:)?org_id>", organization_data["id"]),
                (r"<(?:[^:>]+:)?org_identifier>", organization_data["slug"]),
                (r"<(?:[^:>]+:)?source_id>", source_data_dcatus["id"]),
                (r"<(?:[^:>]+:)?job_id>", job_data_dcatus["id"]),
                (r"<(?:[^:>]+:)?error_type>", "record"),
                (r"<(?:[^:>]+:)?record_id>", record_data_dcatus[0]["id"]),
                (r"<(?:[^:>]+:)?error_id>", record_error_data[0]["id"]),
                (r"<(?:[^:>]+:)?dataset_slug>", dataset_data["slug"]),
            ]
            cleaned_route_rule = route.rule
            for old, new in replacements:
                cleaned_route_rule = re.sub(old, new, cleaned_route_rule)

            for method in route.methods:
                client_method = getattr(client, method.lower(), None)
                res = client_method(cleaned_route_rule)

                # check if route.endpoint matches any regex in special_assertion_map
                re_match_route_list = list(
                    filter(lambda x: re.match(x, route.endpoint), special_assertion_map)
                )

                # throw exception if route endpoint matches more than one regex in special_assertion_map
                if len(re_match_route_list) > 1:
                    raise Exception(
                        f"Regex error: more than one match for {route.endpoint} :: {re_match_route_list}"
                    )

                # check our method regex next if we have a match to the route endpoint
                if len(re_match_route_list):
                    re_match_method_list = list(
                        filter(
                            lambda x: re.match(x, method),
                            special_assertion_map[re_match_route_list[0]],
                        )
                    )

                # if route matches a regex in special_assertion_map
                if len(re_match_route_list) and len(re_match_method_list):
                    for key, val in special_assertion_map[re_match_route_list[0]][
                        re_match_method_list[0]
                    ].items():
                        try:
                            assert getattr(res, key) == val
                        except Exception as e:
                            raise Exception(
                                f"{re_match_route_list[0]} fails {re_match_method_list[0]} on {cleaned_route_rule} \
                                        for {repr(e)} reason"
                            )

                # test other non-whitelisted routes
                else:
                    if not default_assertion_map.get(method):
                        continue  # throw away METHODS we don't explicitly test for
                    try:
                        # replace res assertion values with real data
                        replacements = [
                            ("<cleaned_route_rule>", cleaned_route_rule),
                        ]

                        expected_location = default_assertion_map[method].get(
                            str(getattr(res, "status_code"))
                        )

                        if expected_location is None:
                            assert expected_location == res.location
                            continue

                        for old, new in replacements:
                            expected_location = re.sub(old, new, expected_location)

                        assert expected_location == res.location
                    except Exception as e:
                        raise Exception(
                            f"{route.endpoint} fails {method} on {cleaned_route_rule} \
                                for {repr(e)} reason"
                        )

    def test_client_response_on_error(self, client):
        # ignore routes which aren't public GETS and don't accept args
        whitelisted_route_regex = r"((main|api)?(?:\.)?(add|edit|cancel|update|delete|trigger|view)?(?:_)?(static|index|callback|json_builder_query|view_metrics|view_validators|validator|log(in|out)|organization(?:s)?|harvest_source|harvest_job|harvest_record)|openapi.+|api_latest_redirect|)"

        # some endpoints respond with JSON
        json_responses_map = {
            "api_v1.get_harvest_record": '{"error":"Not Found"}\n',
            "api_v1.get_harvest_record_raw": '{"error":"Not Found"}\n',
            "api_v1.get_all_harvest_record_errors": '{"error":"Not Found"}\n',
            "api_v1.get_harvest_error": '{"error":"Not Found"}\n',
        }
        # some respond with a template
        # ruff: noqa: E501
        templated_responses_map = {
            "main.view_organization": {
                "GET": "Looks like you navigated to an organization that doesn't exist",
            },
            "main.update_organization_actions": {
                "POST": 'You should be redirected automatically to the target URL: <a href="/organization/1234">/organization/1234</a>',
            },
            "main.view_harvest_source": {
                "GET": "Looks like you navigated to a harvest source that doesn't exist",
            },
            "main.update_harvest_source_actions": {
                "POST": 'You should be redirected automatically to the target URL: <a href="/harvest_source/1234">/harvest_source/1234</a>',
            },
            "main.view_harvest_job": {
                "GET": "Looks like you navigated to a harvest job that doesn't exist"
            },
            "api_v1.download_harvest_errors_by_job": {
                "GET": "Invalid error type. Must be 'job' or 'record'"
            },
            "api_v1.download_current_record_issues_by_source": {
                "GET": "record_error_id,identifier,title,harvest_record_id,"
                "record_error_type,severity,message,date_created"
            },
        }
        for route in client.application.url_map.iter_rules():
            if re.match(whitelisted_route_regex, route.endpoint):
                continue

            cleaned_route_rule = re.sub(r"(\<.*?\>)", str(uuid.uuid4()), route.rule)

            for method in route.methods:
                if method in ["HEAD", "OPTIONS"]:
                    continue  # we get no response body from these methods, so skip them
                client_method = getattr(client, method.lower(), None)
                print(route, route.endpoint, method)
                res = client_method(cleaned_route_rule)

                if route.endpoint in json_responses_map:
                    try:
                        # assert against a decoded byte-string
                        assert res.data.decode() == json_responses_map[route.endpoint]
                    except Exception:
                        raise Exception(
                            f"{route.endpoint} fails to map {res.data.decode()} to json_responses_map"
                        )
                else:
                    try:
                        # assert against a substring in the byte-string response
                        assert (
                            templated_responses_map[route.endpoint][method].encode()
                            in res.data
                        )
                    except Exception:
                        raise Exception(
                            f"{route.endpoint} fails to map {templated_responses_map[route.endpoint]} substring to response"
                        )


class TestLoginAuthHeaders:
    def test_login_required_basic_auth_header_uses_web_session(self, client):
        with client.session_transaction() as session:
            session["user"] = "test.user@gsa.gov"

        headers = {"Authorization": "Basic Zm9vOmJhcg=="}
        response = client.get("/organization/add", headers=headers)

        assert response.status_code == 200

    def test_login_required_no_token(self, client):
        headers = {"Content-Type": "application/json"}
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "test-org"}
        response = client.get("/organization/add", json=data, headers=headers)
        assert response.status_code == 401
        assert response.data.decode() == "error: X-API-Key header missing"

    def test_login_required_valid_token(self, app, client):
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "test-org"}
        response = client.get("/organization/add", json=data, headers=headers)
        assert response.status_code == 200

    def test_login_required_rejects_session_secret_as_api_token(self, app, client):
        headers = {
            "X-API-Key": app.config["SECRET_KEY"],
            "Content-Type": "application/json",
        }
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "test-org"}
        response = client.get("/organization/add", json=data, headers=headers)
        assert response.status_code == 401
        assert response.data.decode() == "error: Unauthorized"

    def test_add_organization_invalid_slug_rejected(self, app, client):
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "Test_Org"}
        response = client.post("/api/v1/organization/add", json=data, headers=headers)
        assert response.status_code == 422

    def test_login_required_invalid_token(self, client):
        headers = {
            "X-API-Key": "invalid_token",
            "Content-Type": "application/json",
        }
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "test-org"}
        response = client.get("/organization/add", json=data, headers=headers)
        assert response.status_code == 401
        assert response.data.decode() == "error: Unauthorized"

    def test_login_required_invalid_token_logs_rejection(self, client, caplog):
        caplog.set_level("INFO", logger="harvest_admin")
        headers = {
            "X-API-Key": "invalid_token",
            "Content-Type": "application/json",
        }
        data = {"name": "Test Org", "logo": "test_logo.png", "slug": "test-org"}

        response = client.get("/organization/add", json=data, headers=headers)

        assert response.status_code == 401
        assert "API auth rejected: invalid API key header" in caplog.text


class TestLoginLogging:
    def test_login_route_logs_start(self, client, caplog):
        caplog.set_level("INFO", logger="harvest_admin")

        response = client.get("/login")

        assert response.status_code == 302
        assert "Login initiated from ip=" in caplog.text

    def test_callback_logs_successful_login(self, client, interface, caplog):
        caplog.set_level("INFO", logger="harvest_admin")
        ok, user = interface.add_user(
            {"email": "test.user@gsa.gov", "name": "Test User"}
        )
        assert ok is True
        assert user.email == "test.user@gsa.gov"

        with client.session_transaction() as sess:
            sess["state"] = "expected-state"

        token_response = Mock()
        token_response.status_code = 200
        token_response.json.return_value = {"id_token": "encoded-token"}

        with (
            patch("app.main.auth.create_client_assertion", return_value="assertion"),
            patch("app.main.auth.requests.post", return_value=token_response),
            patch(
                "app.main.auth.jwt.decode",
                return_value={
                    "email": "test.user@gsa.gov",
                    "sub": "login-gov-subject",
                },
            ),
        ):
            response = client.get("/callback?code=abc123&state=expected-state")

        assert response.status_code == 302
        assert "Login callback received" in caplog.text
        assert "event=user_login" in caplog.text
        assert "method=login.gov" in caplog.text
        assert "user=test.user@gsa.gov" in caplog.text

    def test_callback_redirects_to_next_url(self, client, interface, caplog):
        caplog.set_level("INFO", logger="harvest_admin")
        ok, user = interface.add_user(
            {"email": "test.user@gsa.gov", "name": "Test User"}
        )
        assert ok is True
        assert user.email == "test.user@gsa.gov"

        with client.session_transaction() as sess:
            sess["state"] = "expected-state"
            sess["next"] = "http://localhost/harvest_source/edit/some-source-id"

        token_response = Mock()
        token_response.status_code = 200
        token_response.json.return_value = {"id_token": "encoded-token"}

        with (
            patch("app.main.auth.create_client_assertion", return_value="assertion"),
            patch("app.main.auth.requests.post", return_value=token_response),
            patch(
                "app.main.auth.jwt.decode",
                return_value={
                    "email": "test.user@gsa.gov",
                    "sub": "login-gov-subject",
                },
            ),
        ):
            response = client.get("/callback?code=abc123&state=expected-state")

        assert response.status_code == 302
        assert (
            response.location == "http://localhost/harvest_source/edit/some-source-id"
        )

    def test_callback_logs_token_exchange_failure(self, client, caplog):
        caplog.set_level("INFO", logger="harvest_admin")

        with client.session_transaction() as sess:
            sess["state"] = "expected-state"

        failed_response = Mock()
        failed_response.status_code = 400
        failed_response.text = "invalid_grant"

        with (
            patch("app.main.auth.create_client_assertion", return_value="assertion"),
            patch("app.main.auth.requests.post", return_value=failed_response),
        ):
            response = client.get("/callback?code=bad-code&state=expected-state")

        assert response.status_code == 400
        assert (
            "Login callback failed: token endpoint returned status=400" in caplog.text
        )

    def test_callback_logs_unregistered_user(self, client, caplog):
        caplog.set_level("INFO", logger="harvest_admin")

        with client.session_transaction() as sess:
            sess["state"] = "expected-state"

        token_response = Mock()
        token_response.status_code = 200
        token_response.json.return_value = {"id_token": "encoded-token"}

        with (
            patch("app.main.auth.create_client_assertion", return_value="assertion"),
            patch("app.main.auth.requests.post", return_value=token_response),
            patch(
                "app.main.auth.jwt.decode",
                return_value={
                    "email": "unregistered@gsa.gov",
                    "sub": "login-gov-subject",
                },
            ),
        ):
            response = client.get("/callback?code=abc123&state=expected-state")

        assert response.status_code == 302
        assert "event=login_rejected" in caplog.text
        assert "reason=unregistered_user" in caplog.text
        assert "method=login.gov" in caplog.text
        assert "user=unregistered@gsa.gov" in caplog.text


class TestAuditLogging:
    def test_api_add_organization_logs_actor(self, app, client, caplog):
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Audit Org",
            "logo": "test_logo.png",
            "slug": "audit-org",
        }
        caplog.set_level(logging.INFO, logger="harvest_admin")

        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        assert response.status_code == 201
        assert "Audit create organization" in caplog.text
        assert "user=<api_token>" in caplog.text
        assert "auth_type=api_token" in caplog.text

    def test_web_edit_organization_logs_actor(
        self, app, client, interface, organization_data, caplog
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        interface.add_organization(organization_data)
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"
        caplog.set_level(logging.INFO, logger="harvest_admin")

        response = client.post(
            f"/organization/edit/{organization_data['id']}",
            data={
                "name": "Updated Org",
                "logo": "https://example.com/newlogo.png",
                "organization_type": "City Government",
                "description": "New description",
                "slug": "updated-slug",
            },
        )

        assert response.status_code == 302
        assert "Audit edit organization" in caplog.text
        assert "user=tester@gsa.gov" in caplog.text
        assert "auth_type=session" in caplog.text

    def test_api_delete_organization_logs_actor(
        self, app, client, interface, organization_data, caplog
    ):
        api_token = app.config["API_TOKEN"]
        headers = {"X-API-Key": api_token}
        interface.add_organization(organization_data)
        caplog.set_level(logging.INFO, logger="harvest_admin")

        response = client.delete(
            f"/api/v1/organization/{organization_data['id']}",
            headers=headers,
        )

        assert response.status_code == 200
        assert "Audit delete organization" in caplog.text
        assert f"organization_id={organization_data['id']}" in caplog.text
        assert "user=<api_token>" in caplog.text


class TestHarvestSourceDeleteRedirects:
    @pytest.mark.parametrize(
        ("status", "expected_location"),
        [
            (200, "/harvest_source_list/"),
            (404, "/harvest_source_list/"),
            (409, "/harvest_source/{source_id}"),
            (500, "/harvest_source_list/"),
        ],
    )
    def test_redirects_by_delete_status(
        self, app, client, source_data_dcatus, status, expected_location
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        source_id = source_data_dcatus["id"]
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        with patch(
            "app.deps.db.archive_harvest_source",
            return_value=("archive result", status),
        ):
            response = client.post(
                f"/harvest_source/{source_id}",
                data={"archive": "Archive"},
            )

        assert response.status_code == 302
        assert response.location == expected_location.format(source_id=source_id)


class TestJSONResponses:
    def test_organization_list_prefers_slug_links(
        self, client, interface_with_multiple_jobs, organization_data
    ):
        res = client.get("/organization_list/")

        assert res.status_code == 200
        assert f'/organization/{organization_data["slug"]}"'.encode() in res.data

    def test_organization_list_search_includes_slug_and_aliases(
        self, client, interface_with_multiple_jobs, organization_data
    ):
        res = client.get("/organization_list/")

        assert res.status_code == 200
        assert (
            f'data-meta="{organization_data["name"]} {organization_data["slug"]} '
            f'{" ".join(organization_data["aliases"])}"'.encode() in res.data
        )

    def test_get_organization_by_slug_json(
        self,
        client,
        interface_with_multiple_jobs,
        organization_data,
    ):
        res = client.get(
            f"/api/v1/organization/{organization_data['slug']}",
            headers={"Content-type": "application/json"},
        )
        assert res.status_code == 200
        assert res.is_json
        assert res.json["slug"] == organization_data["slug"]

    def test_get_organization_by_alias_json(
        self,
        client,
        interface_with_multiple_jobs,
        organization_data,
    ):
        res = client.get(
            f"/api/v1/organization/{organization_data['aliases'][0]}",
            headers={"Content-type": "application/json"},
        )
        assert res.status_code == 200
        assert res.is_json
        assert res.json["id"] == organization_data["id"]

    def test_get_organization_by_alias_html(
        self,
        client,
        interface_with_multiple_jobs,
        organization_data,
    ):
        res = client.get(
            f"/organization/{organization_data['aliases'][0]}",
        )
        assert res.status_code == 200
        assert organization_data["name"].encode() in res.data

    def test_get_organization_json(
        self,
        client,
        interface_with_multiple_jobs,
        organization_data,
    ):
        res = client.get(
            f"/api/v1/organization/{organization_data['id']}",
            headers={"Content-type": "application/json"},
        )
        assert res.status_code == 200
        assert res.is_json

    def test_get_missing_organization(
        self,
        client,
        interface_with_multiple_jobs,
        organization_data,
    ):
        res = client.get(
            f"/api/v1/organization/{organization_data['id'].replace('a', 'b')}",
            headers={"Content-type": "application/json"},
        )
        assert res.status_code == 404
        assert res.is_json

    def test_post_organization_uuid_requires_login(
        self, client, interface_with_multiple_jobs, organization_data
    ):
        res = client.post(f'/organization/{organization_data["id"]}')

        assert res.status_code == 302
        assert res.location == "/login"

    @pytest.mark.parametrize(
        "route,status_code,response",
        [
            (
                "/api/v1/harvest_records/?harvest_source_id=2f2652de-91df-4c63-8b53-bfced20b276b",
                200,
                10,
            ),
            (
                "/api/v1/harvest_records/?harvest_job_id=6bce761c-7a39-41c1-ac73-94234c139c76",
                200,
                10,
            ),
            (
                "/api/v1/harvest_records/?harvest_source_id=2f2652de-91df-4c63-8b53-bfced20b276b&facets=status eq success",
                200,
                2,
            ),
            (
                "/api/v1/harvest_records/?harvest_source_id=2f2652de-91df-4c63-8b53-bfced20b276b&facets=ckan_id eq 1234",
                200,
                1,
            ),
            (
                "/api/v1/harvest_records/?harvest_source_id=2f2652de-91df-4c63-8b53-bfced20b276b&facets=status eq success&count=True",
                200,
                2,
            ),
            (
                "/api/v1/harvest_records/?harvest_source_id=2f2652de-91df-4c63-8b53-bfced20b276b&facets=status eq not_status",
                400,
                "Error with query",
            ),
            (
                "/api/v1/organizations/",
                200,
                1,
            ),
            (
                "/api/v1/harvest_sources/",
                200,
                1,
            ),
            (
                "/api/v1/harvest_sources/?facets=schema_type eq dcatus1.1: non-federal",
                404,
                "No harvest_sources found for this query",
            ),
            (
                "/api/v1/harvest_sources/?facets=schema_type startswith_op dcatus",
                200,
                1,
            ),
            (
                "/api/v1/harvest_sources/?facets=schema_type startswith_op nomatch",
                404,
                "No harvest_sources found for this query",
            ),
        ],
    )
    def test_json_builder_query(
        self, client, interface_with_fixture_json, route, status_code, response
    ):
        """Tests against seeded content in `interface_with_fixture_json`"""
        res = client.get(route)
        assert res.status_code == status_code
        try:
            json_res = json.loads(res.data)
            if "count" in json_res:
                assert json_res["count"] == response
            elif "data" in json_res:
                assert len(json_res["data"]) == response
            elif "error" in json_res:
                assert json_res["error"] == response
            else:
                assert len(json_res) == response
        except Exception:
            assert res.data.decode() == response

    def test_organizations(self, client, interface_with_fixture_json):
        """
        checks the content of the json response when navigating to "/organizations/"
        """
        res = client.get("/api/v1/organizations/?envelope=true")
        assert res.status_code == 200

        assert res.json["data"] == [
            {
                "aliases": ["testorg"],
                "code_repo_exempt": False,
                "code_repo_url": None,
                "description": "Fixture org description",
                "id": "d925f84d-955b-4cb7-812f-dcfd6681a18f",
                "logo": "https://example.com/fixture-org-logo.png",
                "name": "Test Org",
                "organization_type": "Federal Government",
                "slug": "fixture-org",
                "source_count": 1,
            }
        ]
        assert "meta" in res.json
        assert "links" in res.json


class TestHarvestRecordRawAPI:
    """Test the HarvestRecord API Raw endpoint."""

    def test_xml_harvest_record_raw(
        self,
        interface,
        organization_data,
        source_data_waf_iso19115_2,
        job_data_waf_iso19115_2,
        client,
    ):
        """
        Test the Raw endpoint for a harvest record with XML source.
        The expectaion is that the XML data is returned as it appears in the
        source_raw of the record.
        """
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_iso19115_2)
        harvest_job = interface.add_harvest_job(job_data_waf_iso19115_2)

        harvest_source = HarvestSource(harvest_job.id)
        harvest_source.acquire_minimum_internal_data()
        harvest_source.acquire_minimum_external_data()
        external_records_to_process = harvest_source.external_records_to_process()

        iso_records = list(external_records_to_process)
        # Filter for the record with 'valid_iso2' in the identifier
        test_iso_2_record = next(
            (
                record
                for record in iso_records
                if "http://localhost:80/iso_2_waf/valid_iso2.xml" == record.identifier
            ),
            None,
        )

        if test_iso_2_record is None:
            raise ValueError(
                "Could not find record with 'valid_iso2.xml' in identifier"
            )

        test_iso_2_record.compare()

        response = client.get(f"/api/v1/harvest_record/{test_iso_2_record.id}/raw")

        assert response.status_code == 200
        assert response.text == test_iso_2_record.source_raw
        assert response.mimetype == "application/xml"

    def test_json_harvest_record_raw(
        self,
        interface,
        organization_data,
        source_data_dcatus,
        job_data_dcatus,
        client,
    ):
        """
        Test the Raw endpoint for a harvest record with JSON source.
        Expected result should display the JSON data as it appears in the
        source_raw of the record.
        """
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        harvest_job = interface.add_harvest_job(job_data_dcatus)

        harvest_source = HarvestSource(harvest_job.id)
        harvest_source.acquire_minimum_internal_data()
        harvest_source.acquire_minimum_external_data()
        external_records_to_process = harvest_source.external_records_to_process()

        # first one is always "cftc-dc1"
        test_record = next(external_records_to_process)
        test_record.compare()

        response = client.get(f"/api/v1/harvest_record/{test_record.id}/raw")

        assert response.status_code == 200
        assert response.json == json.loads(test_record.source_raw)
        assert response.mimetype == "application/json"


class TestAPIBehavior:
    @patch("app.deps.load_manager")
    def test_cancel_in_progress_job(
        self,
        LMMock,
        interface,
        organization_data,
        source_data_dcatus,
        job_data_dcatus,
        app,
        client,
    ):
        """
        Tests whether a redirect to /harvest_job/cancel/<job_id> is given on job
        cancellation with a valid job id
        """
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        # doesn't affect anything but adding anyways.
        job_data_dcatus["status"] = "in_progress"
        job = interface.add_harvest_job(job_data_dcatus)

        # the value itself doesn't matter. we just want to mock stop_job so it completes.
        LMMock.stop_job.return_value = ("a test value", "success")

        headers = {"X-API-Key": app.config["API_TOKEN"]}
        response = client.get(f"/api/v1/harvest_job/cancel/{job.id}", headers=headers)
        assert response.status_code == 302
        assert response.location == f"/harvest_job/{job.id}"

    def test_job_add_rejects_a_second_active_job(
        self, app, client, interface, organization_data, source_data_dcatus
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        headers = {"X-API-Key": app.config["API_TOKEN"]}
        job_data = {
            "harvest_source_id": source_data_dcatus["id"],
            "status": "new",
            "job_type": "harvest",
        }

        first = client.post("/api/v1/harvest_job/add", json=job_data, headers=headers)
        second = client.post("/api/v1/harvest_job/add", json=job_data, headers=headers)

        assert first.status_code == 200
        assert second.status_code == 409
        assert (
            len(interface.get_queued_harvest_jobs_for_source(source_data_dcatus["id"]))
            == 1
        )

    def test_job_add_accepts_scheduled_date(
        self, app, client, interface, organization_data, source_data_dcatus
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        headers = {"X-API-Key": app.config["API_TOKEN"]}
        job_data = {
            "harvest_source_id": source_data_dcatus["id"],
            "status": "new",
            "date_created": "2030-01-01T00:00:00",
        }

        response = client.post(
            "/api/v1/harvest_job/add", json=job_data, headers=headers
        )

        assert response.status_code == 200
        queued = interface.get_queued_harvest_jobs_for_source(source_data_dcatus["id"])
        assert len(queued) == 1
        assert queued[0].date_created.year == 2030

    @pytest.mark.parametrize(
        "invalid_field",
        [
            {"unknown_field": "invalid"},
            {"date_created": "not-a-date"},
            {"records_total": "not-a-number"},
        ],
    )
    def test_job_add_rejects_invalid_field(
        self, app, client, source_data_dcatus, invalid_field
    ):
        headers = {"X-API-Key": app.config["API_TOKEN"]}
        job_data = {
            "harvest_source_id": source_data_dcatus["id"],
            "status": "new",
            **invalid_field,
        }

        with patch(
            "app.api.harvest_jobs.deps.db.enqueue_harvest_job_if_idle"
        ) as enqueue:
            response = client.post(
                "/api/v1/harvest_job/add", json=job_data, headers=headers
            )

        assert response.status_code == 400
        enqueue.assert_not_called()

    def test_job_add_reports_enqueue_error_as_server_error(
        self, app, client, source_data_dcatus, caplog
    ):
        headers = {"X-API-Key": app.config["API_TOKEN"]}
        job_data = {
            "harvest_source_id": source_data_dcatus["id"],
            "status": "new",
        }

        with patch(
            "app.api.harvest_jobs.deps.db.enqueue_harvest_job_if_idle",
            side_effect=RuntimeError("database unavailable"),
        ):
            response = client.post(
                "/api/v1/harvest_job/add", json=job_data, headers=headers
            )

        assert response.status_code == 500
        assert response.json == {"error": "Failed to add harvest job."}
        assert "Failed to add harvest job" in caplog.text

    def test_invalid_harvest_job_type(self, app, client, source_data_dcatus):
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        response = client.get(
            f"/api/v1/harvest_source/harvest/{source_data_dcatus['id']}/invalid-job-type",
            headers=headers,
        )
        assert response.status_code == 404
        assert "error" in response.json

    def test_unversioned_api_redirects_to_latest_version(self, client):
        response = client.get("/api/organizations/?facets=foo")
        assert response.status_code == 308
        assert response.location == "/api/v1/organizations/?facets=foo"

    def test_unversioned_api_redirect_preserves_method_and_body(self, client):
        response = client.post("/api/organization/add", json={"name": "Test"})
        assert response.status_code == 308
        assert response.location == "/api/v1/organization/add"


class TestRenderBlock:
    """Test cases for render_block function."""

    def test_autoescape_enabled_allows_rendering(self, app_with_temp_template):
        """
        Test that render_block escapes the content correctly now that it uses the
        flask app's Jinja environment with autoescape enabled.
        """
        with app_with_temp_template.app_context():
            response = render_block(
                "test_template.html",
                "test_block",
                name="World",
                user_input='<script>alert("XSS")</script>',
            )

            assert isinstance(response, Response)
            assert response.status_code == 200
            assert response.mimetype == "text/html"

            html_content = response.get_data(as_text=True)

            # Check that safe content is preserved
            assert "<p>Hello World!</p>" in html_content

            # Check that dangerous content is escaped
            assert '<script>alert("XSS")</script>' not in html_content
            assert "&lt;script&gt;alert(&#34;XSS&#34;)&lt;/script&gt;" in html_content

    def test_autoescape_disabled_raises_exception(
        self, app_with_temp_template, monkeypatch
    ):
        """
        Test that render_block raises UnsafeTemplateEnvError when autoescape is disabled.
        """
        with app_with_temp_template.app_context():
            # Temporarily disable autoescape on the Jinja environment
            monkeypatch.setattr(app_with_temp_template.jinja_env, "autoescape", False)

            with pytest.raises(UnsafeTemplateEnvError) as exc_info:
                render_block(
                    "test_template.html",
                    "test_block",
                    name="World",
                    user_input='<script>alert("XSS")</script>',
                )

            assert "Jinja autoescape is disabled" in str(exc_info.value)


class TestRecordIssueSeverityAPI:
    """Severity filtering on the record-issue endpoints.

    The seeded fixtures contain only errors (severity falls to the column's
    "error" server default), so each test adds its own warning row rather than
    changing the shared fixture, whose row count other suites assert on.

    Counts and ids here are derived from the fixture data rather than written
    out, so adding or removing seeded rows doesn't strand this class.
    """

    # Nothing here reads the type column and nothing validates it against
    # dcatus_validation.content_warnings, so a synthetic type says what this row is.
    # Naming a real warning would imply a coupling that doesn't exist, and would
    # rot when that rule is renamed or dropped -- as invalid_iri just was.
    WARNING_TYPE = "TestException"
    WARNING_MESSAGE = "a synthetic warning row"

    @pytest.fixture
    def warning_record_id(self, record_error_data) -> str:
        """A seeded record carrying more than one error.

        Picking a record that already has several errors means the severity
        filters have something to narrow on both sides: the added warning has
        to be separated from real siblings, not from an empty set.
        """
        error_counts = Counter(e["harvest_record_id"] for e in record_error_data)
        return next(record_id for record_id, count in error_counts.items() if count > 1)

    @pytest.fixture
    def seeded_error_count(self, warning_record_id, record_error_data) -> int:
        """How many seeded errors belong to `warning_record_id`."""
        return len(
            [
                e
                for e in record_error_data
                if e["harvest_record_id"] == warning_record_id
            ]
        )

    @pytest.fixture
    def interface_with_warning(
        self, interface_with_fixture_json, job_data_dcatus, warning_record_id
    ):
        interface_with_fixture_json.add_harvest_record_error(
            {
                "harvest_record_id": warning_record_id,
                "harvest_job_id": job_data_dcatus["id"],
                "message": self.WARNING_MESSAGE,
                "type": self.WARNING_TYPE,
                "severity": "warning",
            }
        )
        return interface_with_fixture_json

    def test_collection_defaults_to_all_issues(
        self, client, interface_with_warning, record_error_data
    ):
        """No severity param returns both severities, per #799.

        Job-level reads default to every issue and surface `severity` on each
        row rather than filtering; this endpoint matches that. The severity of
        each row is in the response, so nothing is ambiguous.
        """
        res = client.get("/api/v1/harvest_record_errors/?paginate=False")

        assert res.status_code == 200
        assert {e["severity"] for e in res.json} == {"error", "warning"}
        assert len(res.json) == len(record_error_data) + 1

    def test_severity_facet_is_not_double_filtered(
        self, client, interface_with_warning
    ):
        """The facet DSL reaches severity without competing with a default.

        Nothing is injected when severity is absent, so a severity facet is the
        only condition on the column and can't be ANDed into an empty result.
        """
        res = client.get(
            "/api/v1/harvest_record_errors/?facets=severity eq warning&paginate=False"
        )

        assert res.status_code == 200
        assert {e["severity"] for e in res.json} == {"warning"}

    def test_collection_severity_warning(self, client, interface_with_warning):
        """?severity=warning returns only the warning row."""
        res = client.get("/api/v1/harvest_record_errors/?severity=warning")

        assert res.status_code == 200
        assert [e["severity"] for e in res.json] == ["warning"]
        assert res.json[0]["message"] == self.WARNING_MESSAGE

    def test_collection_severity_error_excludes_warnings(
        self, client, interface_with_warning, record_error_data
    ):
        """?severity=error excludes warnings.

        count=True returns an int rather than rows, so the count is the only
        observable here -- and it is the assertion: it has to come back one
        short of the total for the warning to have been excluded.
        """
        res = client.get(
            "/api/v1/harvest_record_errors/?severity=error&paginate=False&count=True"
        )

        assert res.status_code == 200
        # every seeded issue is an error; this class's warning is filtered out
        assert res.json["count"] == len(record_error_data)

    def test_collection_severity_is_case_sensitive(
        self, client, interface_with_warning
    ):
        """The DB enum is lowercase, so "Warning" is a client error, not a match."""
        res = client.get("/api/v1/harvest_record_errors/?severity=Warning")

        assert res.status_code == 400
        assert "Invalid severity" in res.json["error"]

    def test_collection_invalid_severity(self, client, interface_with_warning):
        res = client.get("/api/v1/harvest_record_errors/?severity=bogus")

        assert res.status_code == 400
        assert "Invalid severity" in res.json["error"]
        assert "error, warning" in res.json["error"]
        # the rejected value is deliberately not echoed back (CodeQL: information
        # exposure through an exception)
        assert "bogus" not in res.json["error"]

    def test_collection_severity_composes_with_facets(
        self, client, interface_with_warning, warning_record_id, seeded_error_count
    ):
        """severity narrows a non-severity facet rather than replacing it.

        Asserting every row still belongs to the faceted record is the point:
        were severity replacing the facet instead of narrowing it, the
        severities alone would still look right while other records' issues
        leaked into the response.
        """
        route = (
            "/api/v1/harvest_record_errors/"
            f"?facets=harvest_record_id eq {warning_record_id}"
        )

        errors = client.get(f"{route}&severity=error")
        assert errors.status_code == 200
        assert {e["severity"] for e in errors.json} == {"error"}
        assert {e["harvest_record_id"] for e in errors.json} == {warning_record_id}
        assert len(errors.json) == seeded_error_count

        warnings = client.get(f"{route}&severity=warning")
        assert warnings.status_code == 200
        assert [e["severity"] for e in warnings.json] == ["warning"]
        assert {e["harvest_record_id"] for e in warnings.json} == {warning_record_id}

    def test_severity_ignored_on_other_models(
        self, client, interface_with_warning, job_error_data
    ):
        """harvest_job_error has no severity column; the param must not leak there.

        These rows have no severity to assert against, so the check is that the
        seeded job error comes back untouched. An empty result would surface as
        the query's 404 rather than as a short list.
        """
        res = client.get("/api/v1/harvest_job_errors/?severity=warning")

        assert res.status_code == 200
        assert [e["message"] for e in res.json] == [job_error_data["message"]]

    def test_record_route_reaches_warnings(
        self, client, interface_with_warning, warning_record_id
    ):
        res = client.get(
            f"/api/v1/harvest_record/{warning_record_id}/errors?severity=warning"
        )

        assert res.status_code == 200
        assert [e["severity"] for e in res.json] == ["warning"]

    def test_record_route_defaults_to_all_issues(
        self, client, interface_with_warning, warning_record_id, seeded_error_count
    ):
        """No param returns both severities here too.

        Worth asserting separately: the interface function this route calls
        still defaults to "error", so the route has to pass None explicitly.
        """
        res = client.get(f"/api/v1/harvest_record/{warning_record_id}/errors")

        assert res.status_code == 200
        assert {e["severity"] for e in res.json} == {"error", "warning"}
        # the record's seeded errors plus this class's warning
        assert len(res.json) == seeded_error_count + 1

    def test_record_route_invalid_severity(
        self, client, interface_with_warning, warning_record_id
    ):
        """A bad severity is a 400, not the route's catch-all 404."""
        res = client.get(
            f"/api/v1/harvest_record/{warning_record_id}/errors?severity=bogus"
        )

        assert res.status_code == 400
        assert "Invalid severity" in res.json["error"]


class TestOrganizationCodeRepoFields:
    """Test cases for code_repo_url and code_repo_exempt fields."""

    def test_add_organization_with_code_repo_url(self, app, client, interface):
        """Test creating organization with code repository URL."""
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Test Agency",
            "slug": "test-agency",
            "code_repo_url": "https://github.com/test-agency",
        }
        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        assert response.status_code == 201
        response_data = response.get_json()
        assert response_data["code_repo_url"] == "https://github.com/test-agency"
        assert response_data["code_repo_exempt"] is False

        # Verify organization saved with code_repo_url
        org = interface.get_organization(response_data["id"])
        assert org.code_repo_url == "https://github.com/test-agency"

    def test_add_organization_with_code_repo_exempt(self, app, client, interface):
        """Test creating organization with exempt flag."""
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Exempt Agency",
            "slug": "exempt-agency",
            "code_repo_exempt": True,
        }
        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        assert response.status_code == 201
        response_data = response.get_json()
        assert response_data["code_repo_exempt"] is True
        assert response_data["code_repo_url"] is None

        # Verify organization saved with code_repo_exempt
        org = interface.get_organization(response_data["id"])
        assert org.code_repo_exempt is True

    def test_add_organization_invalid_url_protocol(self, app, client):
        """Test URL validation rejects non-http protocols."""
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Test Agency",
            "slug": "test-agency-invalid",
            "code_repo_url": "ftp://github.com/test",
        }
        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        assert response.status_code == 422
        response_data = response.get_json()
        assert "detail" in response_data
        assert "code_repo_url" in response_data["detail"]
        assert "URL must start with http" in str(response_data["detail"])

    def test_add_organization_empty_url(self, app, client, interface):
        """Test empty URL is accepted (field is optional)."""
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Test Agency Empty URL",
            "slug": "test-agency-empty",
            "code_repo_url": "",
        }
        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        assert response.status_code == 201
        response_data = response.get_json()
        assert response_data["code_repo_url"] is None

    def test_add_organization_conflict_warning(self, app, client):
        """Test warning appears when both URL and exempt flag set."""
        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": "Conflicted Agency",
            "slug": "conflicted-agency",
            "code_repo_url": "https://github.com/test",
            "code_repo_exempt": True,
        }
        response = client.post("/api/v1/organization/add", json=data, headers=headers)

        # Organization should be created with a warning (not an error)
        assert response.status_code == 201
        response_data = response.get_json()
        assert "warning" in response_data
        assert "both a repository URL and an exemption" in response_data["warning"]
        assert response_data["code_repo_url"] == "https://github.com/test"
        assert response_data["code_repo_exempt"] is True

    def test_edit_organization_add_code_repo_url(
        self, app, client, interface, organization_data
    ):
        """Test editing organization to add repository URL."""
        # Create org without URL
        interface.add_organization(organization_data)

        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }
        data = {
            "name": organization_data["name"],
            "slug": organization_data["slug"],
            "code_repo_url": "https://github.com/test-org",
        }
        response = client.post(
            f"/api/v1/organization/edit/{organization_data['id']}",
            json=data,
            headers=headers,
        )

        assert response.status_code == 200
        # Verify URL saved
        updated_org = interface.get_organization(organization_data["id"])
        assert updated_org.code_repo_url == "https://github.com/test-org"

    def test_edit_organization_with_both_fields_allows_partial_update(
        self, app, client, interface, organization_data
    ):
        """Test that partial updates work when org has both URL and exempt flag set."""
        # Create org with both fields set
        org_data = organization_data.copy()
        org_data["code_repo_url"] = "https://github.com/test-org"
        org_data["code_repo_exempt"] = True
        interface.add_organization(org_data)

        api_token = app.config["API_TOKEN"]
        headers = {
            "X-API-Key": api_token,
            "Content-Type": "application/json",
        }

        # Update only the name (reproducing the bug scenario)
        data = {"name": "Renamed Organization"}
        response = client.post(
            f"/api/v1/organization/edit/{org_data['id']}",
            json=data,
            headers=headers,
        )

        # Should succeed with warning
        assert response.status_code == 200
        response_data = response.get_json()
        assert "warning" in response_data
        assert "both a repository URL and an exemption" in response_data["warning"]

        # Verify name was updated and fields preserved
        updated_org = interface.get_organization(org_data["id"])
        assert updated_org.name == "Renamed Organization"
        assert updated_org.code_repo_url == "https://github.com/test-org"
        assert updated_org.code_repo_exempt is True

    def test_organization_detail_displays_code_repo_fields(
        self, client, interface, organization_data
    ):
        """Test organization detail page shows repository fields."""
        # Create org with code repo URL
        org_data = organization_data.copy()
        org_data["code_repo_url"] = "https://github.com/GSA"
        interface.add_organization(org_data)

        response = client.get(f"/organization/{org_data['id']}")
        assert response.status_code == 200
        response_text = response.data.decode()
        assert (
            "Code repo URL" in response_text or "Code Repository URL" in response_text
        )
        assert "https://github.com/GSA" in response_text


def test_harvest_source_list_displays_description(
    client, interface, organization_data, source_data_dcatus
):
    """Test that harvest source list shows description column."""
    interface.add_organization(organization_data)
    source_data_dcatus["description"] = "Test harvest source description"
    interface.add_harvest_source(source_data_dcatus)

    response = client.get("/harvest_source_list/")
    assert response.status_code == 200
    response_text = response.data.decode()
    assert "Description" in response_text
    assert "Test harvest source description" in response_text


def test_harvest_source_list_hides_url_column(
    client, interface, organization_data, source_data_dcatus
):
    """Test that URL column is replaced by description in list view."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)

    response = client.get("/harvest_source_list/")
    assert response.status_code == 200
    response_text = response.data.decode()
    assert '<th scope="col">URL</th>' not in response_text
    assert '<th scope="col">Description</th>' in response_text


def test_harvest_source_detail_displays_description(
    client, interface, organization_data, source_data_dcatus
):
    """Test that harvest source detail page shows description."""
    interface.add_organization(organization_data)
    source_data_dcatus["description"] = "Detailed source description"
    source = interface.add_harvest_source(source_data_dcatus)

    response = client.get(f"/harvest_source/{source.id}")
    assert response.status_code == 200
    response_text = response.data.decode()
    assert "Detailed source description" in response_text


def test_harvest_source_list_search_includes_description(
    client, interface, organization_data, source_data_dcatus
):
    """Test that filter.js searches description field via data-meta."""
    interface.add_organization(organization_data)
    source_data_dcatus["description"] = "Environmental monitoring data"
    interface.add_harvest_source(source_data_dcatus)

    response = client.get("/harvest_source_list/")
    assert response.status_code == 200
    response_text = response.data.decode()
    assert "Environmental monitoring data" in response_text
    assert "data-meta=" in response_text


class TestHarvestSourceListFilters:
    """The harvest source list filters by frequency, schema and source type."""

    SOURCES = [
        ("Weekly DCAT 3", "weekly", "dcatus3.0", "document"),
        ("Weekly DCAT 1.1", "weekly", "dcatus1.1: federal", "document"),
        ("Daily ISO WAF", "daily", "iso19115_2", "waf"),
        ("Archived weekly DCAT 3", "weekly", "dcatus3.0", "document"),
    ]

    @pytest.fixture(autouse=True)
    def sources(self, interface, organization_data):
        interface.add_organization(organization_data)
        for i, (name, frequency, schema_type, source_type) in enumerate(self.SOURCES):
            source = interface.add_harvest_source(
                {
                    "name": name,
                    "notification_emails": ["email@example.com"],
                    "organization_id": organization_data["id"],
                    "frequency": frequency,
                    "url": f"http://localhost/filter-test/{i}.json",
                    "schema_type": schema_type,
                    "source_type": source_type,
                    "notification_frequency": "always",
                }
            )
            if name.startswith("Archived"):
                interface.archive_harvest_source(source.id, "test@example.com")

    @staticmethod
    def listed(html):
        return set(re.findall(r'<a href="/harvest_source/[^"]+">([^<]+)</a>', html))

    @staticmethod
    def options(html, name):
        select = re.search(
            rf'<select[^>]*name="{name}"[^>]*>(.*?)</select>', html, re.S
        )
        return re.findall(r">([^<]+)</option>", select.group(1))

    def test_no_filters_counts_every_value(self, client):
        html = client.get("/harvest_source_list/").data.decode()
        assert self.listed(html) == {
            "Weekly DCAT 3",
            "Weekly DCAT 1.1",
            "Daily ISO WAF",
        }
        assert "<strong>3</strong>" in html
        assert self.options(html, "frequency") == [
            "All (3)",
            "manual (0)",
            "daily (1)",
            "weekly (2)",
            "biweekly (0)",
            "monthly (0)",
        ]
        assert "dcatus3.0 (1)" in self.options(html, "schema_type")
        assert "waf (1)" in self.options(html, "source_type")

    def test_filter_by_schema_type(self, client):
        html = client.get("/harvest_source_list/?schema_type=dcatus3.0").data.decode()
        assert self.listed(html) == {"Weekly DCAT 3"}
        assert "<strong>1</strong>" in html
        assert '<option value="dcatus3.0" selected>' in html
        assert "Clear filters" in html

    def test_counts_follow_the_other_filters(self, client):
        html = client.get("/harvest_source_list/?frequency=weekly").data.decode()
        assert self.listed(html) == {"Weekly DCAT 3", "Weekly DCAT 1.1"}
        # The frequency dropdown ignores its own selection...
        assert "daily (1)" in self.options(html, "frequency")
        # ...while the other dropdowns count only weekly sources.
        schema = self.options(html, "schema_type")
        assert "All (2)" in schema
        assert "iso19115_2 (0)" in schema
        assert "dcatus1.1: federal (1)" in schema

    def test_filters_combine(self, client):
        html = client.get(
            "/harvest_source_list/?frequency=weekly&schema_type=dcatus1.1:+federal"
        ).data.decode()
        assert self.listed(html) == {"Weekly DCAT 1.1"}

    def test_unknown_values_are_ignored(self, client):
        response = client.get("/harvest_source_list/?frequency=hourly&source_type=")
        assert response.status_code == 200
        html = response.data.decode()
        assert len(self.listed(html)) == 3
        assert "Clear filters" not in html

    def test_filters_include_archived_sources_when_shown(self, client):
        html = client.get(
            "/harvest_source_list/?show_archived=true&schema_type=dcatus3.0"
        ).data.decode()
        assert self.listed(html) == {"Weekly DCAT 3", "Archived weekly DCAT 3"}
        assert '<input type="hidden" name="show_archived" value="true">' in html

    def test_archived_toggle_keeps_filters(self, client):
        html = client.get("/harvest_source_list/?schema_type=dcatus3.0").data.decode()
        assert (
            "/harvest_source_list/?show_archived=true&amp;schema_type=dcatus3.0" in html
        )

    def test_schema_type_column(self, client):
        html = client.get("/harvest_source_list/").data.decode()
        assert '<th scope="col">Schema type</th>' in html
        assert '<td data-label="Schema type">iso19115_2</td>' in html


class TestOrganizationEditAPIValidation:
    """The edit API validates its input with the same rules as create."""

    @pytest.fixture
    def headers(self, app):
        return {
            "X-API-Key": app.config["API_TOKEN"],
            "Content-Type": "application/json",
        }

    @pytest.fixture
    def org(self, interface, organization_data):
        interface.add_organization(organization_data)
        return organization_data

    def edit(self, client, org_id, data, headers):
        return client.post(
            f"/api/v1/organization/edit/{org_id}", json=data, headers=headers
        )

    def test_valid_edit_succeeds(self, client, interface, org, headers):
        response = self.edit(
            client,
            org["id"],
            {
                "name": "Renamed Org",
                "slug": "renamed-org-2",
                "organization_type": "Non-Profit",
                "aliases": ["renamed"],
            },
            headers,
        )

        assert response.status_code == 200
        assert response.get_json() == {"message": f"Updated org with ID: {org['id']}"}
        updated = interface.get_organization(org["id"])
        assert updated.name == "Renamed Org"
        assert updated.slug == "renamed-org-2"
        assert updated.organization_type == "Non-Profit"
        assert updated.aliases == ["renamed"]

    def test_keeping_its_own_slug_succeeds(self, client, interface, org, headers):
        response = self.edit(
            client, org["id"], {"name": "Same Slug", "slug": org["slug"]}, headers
        )

        assert response.status_code == 200
        assert interface.get_organization(org["id"]).name == "Same Slug"

    def test_edit_without_slug_succeeds(self, client, interface, org, headers):
        response = self.edit(
            client, org["id"], {"description": "New description"}, headers
        )

        assert response.status_code == 200
        updated = interface.get_organization(org["id"])
        assert updated.description == "New description"
        assert updated.slug == org["slug"]

    @pytest.mark.parametrize(
        "slug,message",
        [
            ("Fixture-Org", SLUG_ERROR_MESSAGE),
            ("fixture_org", SLUG_ERROR_MESSAGE),
            ("fixture org", SLUG_ERROR_MESSAGE),
            ("", SLUG_ERROR_MESSAGE),
            ("fixture-org\n", SLUG_ERROR_MESSAGE),
            ("a" * 101, "Longer than maximum length 100."),
            (None, "Field may not be null."),
        ],
    )
    def test_invalid_slug_is_rejected(
        self, client, interface, org, headers, slug, message
    ):
        response = self.edit(client, org["id"], {"slug": slug}, headers)

        assert response.status_code == 400
        assert response.get_json() == {"error": f"slug: {message}"}
        assert interface.get_organization(org["id"]).slug == org["slug"]

    def test_slug_of_max_length_is_accepted(self, client, interface, org, headers):
        response = self.edit(client, org["id"], {"slug": "a" * 100}, headers)

        assert response.status_code == 200
        assert interface.get_organization(org["id"]).slug == "a" * 100

    def test_slug_of_another_org_is_rejected(self, client, interface, org, headers):
        other = interface.add_organization({"name": "Other Org", "slug": "other-org"})

        response = self.edit(client, org["id"], {"slug": "other-org"}, headers)

        assert response.status_code == 400
        assert response.get_json() == {"error": "slug: Slug must be unique."}
        assert interface.get_organization(org["id"]).slug == org["slug"]
        assert interface.get_organization(other.id).slug == "other-org"

    @pytest.mark.parametrize("field", ["not_a_field", "id", "sources"])
    def test_unknown_field_is_rejected(self, client, interface, org, headers, field):
        response = self.edit(
            client, org["id"], {"name": "Renamed Org", field: "x"}, headers
        )

        assert response.status_code == 400
        assert response.get_json() == {"error": f"{field}: Unknown field."}
        assert interface.get_organization(org["id"]).name == org["name"]

    def test_invalid_organization_type_is_rejected(
        self, client, interface, org, headers
    ):
        response = self.edit(
            client, org["id"], {"organization_type": "Not A Real Type"}, headers
        )

        assert response.status_code == 400
        assert response.get_json()["error"].startswith("organization_type: ")
        assert (
            interface.get_organization(org["id"]).organization_type
            == org["organization_type"]
        )

    def test_invalid_code_repo_url_is_rejected(self, client, org, headers):
        response = self.edit(
            client, org["id"], {"code_repo_url": "ftp://github.com/test"}, headers
        )

        assert response.status_code == 400
        assert response.get_json() == {
            "error": "code_repo_url: URL must start with http:// or https://"
        }

    def test_every_invalid_field_is_reported(self, client, org, headers):
        response = self.edit(
            client,
            org["id"],
            {"slug": "Bad", "code_repo_url": "ftp://github.com/test"},
            headers,
        )

        assert response.status_code == 400
        error = response.get_json()["error"]
        assert f"slug: {SLUG_ERROR_MESSAGE}" in error
        assert "code_repo_url: URL must start with http:// or https://" in error

    @pytest.mark.parametrize("code_repo_url", [None, "", "   "])
    def test_blank_code_repo_url_clears_it(
        self, client, interface, organization_data, headers, code_repo_url
    ):
        org_data = organization_data.copy()
        org_data["code_repo_url"] = "https://github.com/test-org"
        interface.add_organization(org_data)

        response = self.edit(
            client, org_data["id"], {"code_repo_url": code_repo_url}, headers
        )

        assert response.status_code == 200
        assert interface.get_organization(org_data["id"]).code_repo_url is None

    def test_non_object_body_is_rejected(self, client, org, headers):
        response = self.edit(client, org["id"], ["slug", "x"], headers)

        assert response.status_code == 400
        assert response.get_json() == {"error": "Invalid input type."}

    @pytest.mark.parametrize("api_key", [None, "invalid_token"])
    def test_auth_is_still_required(self, client, interface, org, api_key):
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["X-API-Key"] = api_key

        response = self.edit(client, org["id"], {"name": "Renamed Org"}, headers)

        assert response.status_code == 401
        assert interface.get_organization(org["id"]).name == org["name"]


class TestPaginationValidation:
    """Test validation of pagination parameters across list endpoints."""

    def test_per_page_zero_returns_empty_array(
        self, client, interface, organization_data, source_data_dcatus
    ):
        """Test that per_page=0 returns HTTP 200 with empty array."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        response = client.get("/api/v1/harvest_sources/?per_page=0&envelope=true")

        assert response.status_code == 200
        assert response.json["data"] == []
        assert "meta" in response.json
        assert "links" in response.json

    def test_per_page_negative_returns_422(
        self, client, interface, organization_data, source_data_dcatus
    ):
        """Test that negative per_page returns HTTP 422 error."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        response = client.get("/api/v1/harvest_sources/?per_page=-5")

        assert response.status_code == 422
        assert "per_page" in response.json.get("error", "").lower()

    def test_per_page_one_returns_results(
        self, client, interface, organization_data, source_data_dcatus
    ):
        """Test that per_page=1 returns exactly one result."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        response = client.get("/api/v1/harvest_sources/?per_page=1&envelope=true")

        assert response.status_code == 200
        data = response.json
        assert len(data["data"]) == 1
        assert "meta" in data
        assert "links" in data

    def test_per_page_validation_consistent_across_endpoints(
        self, client, interface_with_fixture_json
    ):
        """Test that all list endpoints handle per_page=0 and negative values consistently."""
        endpoints = [
            "/api/v1/organizations/",
            "/api/v1/harvest_sources/",
            "/api/v1/harvest_jobs/",
            "/api/v1/harvest_records/",
            "/api/v1/harvest_job_errors/",
            "/api/v1/harvest_record_errors/",
        ]

        for endpoint in endpoints:
            response = client.get(f"{endpoint}?per_page=0&envelope=true")
            assert response.status_code == 200, f"{endpoint} should accept per_page=0"
            assert (
                response.json["data"] == []
            ), f"{endpoint} should return empty data array for per_page=0"

            response = client.get(f"{endpoint}?per_page=-1")
            assert (
                response.status_code == 422
            ), f"{endpoint} should reject negative per_page"
            assert "per_page" in response.json.get("error", "").lower()


class TestQueryParameterValidation:
    """Test that invalid query parameters return proper JSON errors."""

    def test_harvest_record_errors_rejects_harvest_source_id(self, client):
        """Test that harvest_record_errors returns JSON error for harvest_source_id."""
        response = client.get(
            "/api/v1/harvest_record_errors/?harvest_source_id=35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data
        assert "harvest_source_id" in data["error"]
        assert "not a valid parameter" in data["error"]
        assert "/harvest_record_errors/" in data["error"]

    def test_harvest_job_errors_rejects_harvest_source_id(self, client):
        """Test that harvest_job_errors returns JSON error for harvest_source_id."""
        response = client.get(
            "/api/v1/harvest_job_errors/?harvest_source_id=35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data
        assert "harvest_source_id" in data["error"]
        assert "not a valid parameter" in data["error"]
        assert "/harvest_job_errors/" in data["error"]

    def test_harvest_record_errors_accepts_harvest_job_id(
        self, client, interface_with_fixture_json
    ):
        """Test that harvest_record_errors accepts harvest_job_id and filters correctly."""
        job_id = "6bce761c-7a39-41c1-ac73-94234c139c76"
        response = client.get(f"/api/v1/harvest_record_errors/?harvest_job_id={job_id}")

        assert response.status_code == 200
        data = response.get_json()
        records = data["data"] if "data" in data else data
        for record in records:
            assert record["harvest_job_id"] == job_id

    def test_harvest_job_errors_accepts_harvest_job_id(
        self, client, interface_with_fixture_json
    ):
        """Test that harvest_job_errors accepts harvest_job_id and filters correctly."""
        job_id = "6bce761c-7a39-41c1-ac73-94234c139c76"
        response = client.get(f"/api/v1/harvest_job_errors/?harvest_job_id={job_id}")

        assert response.status_code == 200
        data = response.get_json()
        errors = data["data"] if "data" in data else data
        for error in errors:
            assert error["harvest_job_id"] == job_id

    def test_harvest_records_accepts_harvest_source_id(
        self, client, interface_with_fixture_json
    ):
        """Test that harvest_records accepts harvest_source_id and filters correctly."""
        source_id = "2f2652de-91df-4c63-8b53-bfced20b276b"
        response = client.get(f"/api/v1/harvest_records/?harvest_source_id={source_id}")

        assert response.status_code == 200
        data = response.get_json()
        records = data["data"] if "data" in data else data
        for record in records:
            assert record["harvest_source_id"] == source_id

    def test_harvest_jobs_accepts_harvest_source_id(
        self, client, interface_with_fixture_json
    ):
        """Test that harvest_jobs accepts harvest_source_id and filters correctly."""
        source_id = "2f2652de-91df-4c63-8b53-bfced20b276b"
        response = client.get(f"/api/v1/harvest_jobs/?harvest_source_id={source_id}")

        assert response.status_code == 200
        data = response.get_json()
        jobs = data["data"] if "data" in data else data
        for job in jobs:
            assert job["harvest_source_id"] == source_id

    def test_organizations_rejects_harvest_source_id(self, client):
        """Test that organizations returns JSON error for harvest_source_id."""
        response = client.get(
            "/api/v1/organizations/?harvest_source_id=35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data
        assert "harvest_source_id" in data["error"]

    def test_harvest_record_errors_rejects_harvest_source_id_in_facets(self, client):
        """Test that harvest_record_errors returns JSON error for harvest_source_id in facets."""
        response = client.get(
            "/api/v1/harvest_record_errors/?facets=harvest_source_id eq 35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data

    def test_harvest_job_errors_rejects_harvest_source_id_in_facets(self, client):
        """Test that harvest_job_errors returns JSON error for harvest_source_id in facets."""
        response = client.get(
            "/api/v1/harvest_job_errors/?facets=harvest_source_id eq 35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data

    def test_harvest_sources_accepts_organization_id(
        self, client, interface_with_fixture_json, organization_data
    ):
        """Test that harvest_sources accepts organization_id and filters correctly."""
        org_id = organization_data["id"]
        response = client.get(f"/api/v1/harvest_sources/?organization_id={org_id}")

        assert response.status_code == 200
        data = response.get_json()
        sources = data["data"] if "data" in data else data
        assert len(sources) > 0, "Should have at least one source"
        for source in sources:
            assert source["organization_id"] == org_id

    def test_harvest_jobs_rejects_organization_id(self, client):
        """Test that harvest_jobs returns JSON error for organization_id."""
        response = client.get(
            "/api/v1/harvest_jobs/?organization_id=35d79097-243c-414d-b67e-d8484397abc6"
        )

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data
        assert "organization_id" in data["error"]

    def test_harvest_job_errors_ignores_severity(self, client, job_error_data):
        """Test that harvest_job_errors silently ignores severity parameter.

        severity only exists on harvest_record_errors, so it is ignored elsewhere.
        This matches the behavior documented in app/api/query.py line 100.
        """
        response = client.get("/api/v1/harvest_job_errors/?severity=error")

        assert response.status_code in [200, 404]

    def test_harvest_record_errors_accepts_severity(
        self, client, interface_with_fixture_json
    ):
        """Test that harvest_record_errors accepts severity parameter and filters correctly."""
        response = client.get("/api/v1/harvest_record_errors/?severity=error")

        assert response.status_code == 200
        data = response.get_json()
        errors = data["data"] if "data" in data else data
        for error in errors:
            assert error["severity"] == "error"

    def test_organizations_rejects_invalid_param(self, client):
        """Test that organizations returns JSON error for any invalid parameter."""
        response = client.get("/api/v1/organizations/?invalid_param=test")

        assert response.status_code == 400
        assert response.is_json
        data = response.get_json()
        assert "error" in data
        assert "invalid_param" in data["error"]


class TestMetricsPagination:
    @pytest.fixture
    def paginated_metrics(self, interface, source):
        for _ in range(25):
            job = interface.add_harvest_job(
                {"harvest_source_id": source.id, "status": "complete"}
            )
            interface.add_harvest_job_error(
                {"harvest_job_id": job.id, "message": "error", "type": "Exception"}
            )

    @staticmethod
    def current_page(html, section_id):
        section = html.split(f'id="{section_id}"', 1)[1]
        match = re.search(r'aria-label="Page (\d+)"\s+aria-current="page"', section)
        return int(match.group(1))

    @pytest.mark.parametrize(
        "query, jobs_page, errors_page",
        [
            ("", 1, 1),
            ("?jobs_page=2", 2, 1),
            ("?errors_page=2", 1, 2),
            ("?jobs_page=3&errors_page=2", 3, 2),
        ],
    )
    def test_metrics_loads_pages_from_url(
        self, client, paginated_metrics, query, jobs_page, errors_page
    ):
        response = client.get(f"/metrics/{query}")

        html = response.data.decode()
        assert response.status_code == 200
        assert self.current_page(html, "paginated__harvest-jobs") == jobs_page
        assert self.current_page(html, "paginated__harvest-errors") == errors_page

    @pytest.mark.parametrize("page", ["0", "-1", "abc"])
    def test_metrics_defaults_invalid_page_to_first(
        self, client, paginated_metrics, page
    ):
        response = client.get(f"/metrics/?jobs_page={page}&errors_page={page}")

        html = response.data.decode()
        assert response.status_code == 200
        assert self.current_page(html, "paginated__harvest-jobs") == 1
        assert self.current_page(html, "paginated__harvest-errors") == 1

    def test_metrics_clamps_page_beyond_last_to_last(self, client, paginated_metrics):
        response = client.get("/metrics/?jobs_page=999&errors_page=999")

        html = response.data.decode()
        assert response.status_code == 200
        assert self.current_page(html, "paginated__harvest-jobs") == 3
        assert self.current_page(html, "paginated__harvest-errors") == 3

    def test_metrics_out_of_range_page_without_data_renders(self, client):
        response = client.get("/metrics/?jobs_page=999&errors_page=-1")

        assert response.status_code == 200
        assert b"No harvest jobs found in the last 7 days." in response.data

    def test_metrics_pagination_buttons_have_href_attributes(
        self, client, paginated_metrics
    ):
        response = client.get("/metrics/?errors_page=2")

        html = response.data.decode()
        assert 'href="/metrics/?errors_page=2&amp;jobs_page=2"' in html
        assert 'href="/metrics/?errors_page=3"' in html

    def test_metrics_jobs_partial_refreshes_errors_links_out_of_band(
        self, client, paginated_metrics
    ):
        response = client.get(
            "/metrics/?jobs_page=2",
            headers={"HX-Request": "true", "HX-Target": "paginated__harvest-jobs"},
        )

        html = response.data.decode()
        assert response.status_code == 200
        assert '<div id="paginated__harvest-jobs">' in html
        assert '<div id="paginated__harvest-errors" hx-swap-oob="true">' in html
        assert 'href="/metrics/?jobs_page=2&amp;errors_page=2"' in html

    def test_metrics_errors_partial_refreshes_jobs_links_out_of_band(
        self, client, paginated_metrics
    ):
        response = client.get(
            "/metrics/?jobs_page=2&errors_page=2",
            headers={"HX-Request": "true", "HX-Target": "paginated__harvest-errors"},
        )

        html = response.data.decode()
        assert response.status_code == 200
        assert '<div id="paginated__harvest-errors">' in html
        assert '<div id="paginated__harvest-jobs" hx-swap-oob="true">' in html
        assert 'href="/metrics/?jobs_page=1&amp;errors_page=2"' in html

    def test_metrics_jobs_partial_skips_errors_section_without_errors(
        self, client, interface, source
    ):
        for _ in range(15):
            interface.add_harvest_job(
                {"harvest_source_id": source.id, "status": "complete"}
            )

        response = client.get(
            "/metrics/?jobs_page=2",
            headers={"HX-Request": "true", "HX-Target": "paginated__harvest-jobs"},
        )

        assert response.status_code == 200
        assert "paginated__harvest-errors" not in response.data.decode()

    def test_metrics_history_restore_request_renders_full_page(
        self, client, paginated_metrics
    ):
        response = client.get(
            "/metrics/?jobs_page=2",
            headers={"HX-Request": "true", "HX-History-Restore-Request": "true"},
        )

        assert response.status_code == 200
        assert b"Metrics Dashboard" in response.data
        assert b"Recently completed harvest jobs" in response.data

    def test_metrics_htmx_request_without_target_renders_full_page(
        self, client, paginated_metrics
    ):
        response = client.get("/metrics/?jobs_page=2", headers={"HX-Request": "true"})

        assert response.status_code == 200
        assert b"Metrics Dashboard" in response.data


class TestPaginationArrow:
    ARROW_TEMPLATE = (
        "{% from 'components/pagination/pagination_arrow.html' "
        "import pagination_arrow %}"
        "{{ pagination_arrow('next', pagination, htmx_vars, push_url=push_url) }}"
    )

    def render_next_arrow(self, app, push_url):
        htmx_vars = {
            "target_div": "#paginated__datasets",
            "endpoint_url": "/harvest_source/abc",
            "page_param": "page",
        }
        with app.test_request_context("/harvest_source/abc?other=1"):
            return app.jinja_env.from_string(self.ARROW_TEMPLATE).render(
                pagination=Pagination(count=100).to_dict(),
                htmx_vars=htmx_vars,
                push_url=push_url,
            )

    def test_arrow_without_push_url_keeps_htmx_only_link(self, app):
        html = self.render_next_arrow(app, push_url=False)

        assert 'hx-get="/harvest_source/abc?page=2"' in html
        assert "hx-push-url" not in html
        assert "hx-swap" not in html
        assert "href=" not in html.split("<svg")[0]

    def test_arrow_with_push_url_adds_href_and_preserves_args(self, app):
        html = self.render_next_arrow(app, push_url=True)

        assert 'href="/harvest_source/abc?other=1&amp;page=2"' in html
        assert 'hx-get="/harvest_source/abc?other=1&amp;page=2"' in html
        assert 'hx-swap="outerHTML"' in html
        assert 'hx-push-url="true"' in html
