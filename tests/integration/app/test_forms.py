import pytest
from bs4 import BeautifulSoup

from shared.constants import SOURCE_TYPE_VALUES


class TestForms:
    def test_add_organization_requires_type(self, app, client, interface):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        response = client.post(
            "/organization/add",
            data={
                "name": "Untyped Org",
                "slug": "untyped-org",
                "organization_type": "",
            },
        )

        assert response.status_code == 200
        assert b"Organization Type" in response.data
        assert b"This field is required." in response.data
        assert interface.get_all_organizations() == []

    def test_add_organization_strips_string_fields(self, app, client, interface):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        data = {
            "name": "  Test Org  ",
            "logo": "  https://example.com/logo.png  ",
            "description": "  A sample description  ",
            "slug": "  test-slug  ",
            "organization_type": "Federal Government",
        }
        res = client.post("/organization/add", data=data)

        assert res.status_code == 302
        orgs = interface.get_all_organizations()
        assert len(orgs) == 1
        org = orgs[0]
        assert org.name == "Test Org"
        assert org.logo == "https://example.com/logo.png"
        assert org.description == "A sample description"
        assert org.slug == "test-slug"

    def test_add_organization_without_logo_is_allowed(self, app, client, interface):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        data = {
            "name": "No Logo Org",
            "logo": "",
            "description": "An org with no logo provided",
            "slug": "no-logo-org",
            "organization_type": "Federal Government",
        }
        res = client.post("/organization/add", data=data)

        assert res.status_code == 302
        orgs = interface.get_all_organizations()
        org = orgs[0]
        assert org.logo is None

    def test_add_organization_aliases(self, app, client, interface):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        data = {
            "name": "Test Org",
            "logo": "https://example.com/logo.png  ",
            "description": "description  ",
            "slug": "test",
            "organization_type": "Federal Government",
            "aliases": "first, second",
        }
        res = client.post("/organization/add", data=data)

        assert res.status_code == 302
        orgs = interface.get_all_organizations()
        org = orgs[0]
        assert len(org.aliases) == 2
        assert not org.aliases[-1].startswith(" ")

    def test_add_organization_duplicate_slug_validation(self, app, client, interface):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        existing_org = {
            "name": "Existing Org",
            "logo": "https://example.com/existing.png",
            "description": "Existing",
            "slug": "duplicate-slug",
            "organization_type": "Federal Government",
        }

        interface.add_organization(existing_org)

        data = {
            "name": "New Org",
            "logo": "https://example.com/logo.png",
            "description": "Another Org",
            "slug": "duplicate-slug",
            "organization_type": "Federal Government",
        }

        res = client.post("/organization/add", data=data, follow_redirects=False)

        # Form should re-render with validation error (not redirect)
        assert res.status_code == 200
        assert b"Slug must be unique." in res.data

        orgs = interface.get_all_organizations()
        assert len(orgs) == 1
        assert orgs[0].slug == "duplicate-slug"

    def test_add_organization_redirects_to_new_organization(
        self, app, client, interface
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        data = {
            "name": "Redirect Org",
            "logo": "https://example.com/logo.png",
            "slug": "redirect-org",
            "organization_type": "Federal Government",
        }
        res = client.post("/organization/add", data=data)

        org = interface.get_all_organizations()[0]
        assert res.status_code == 302
        assert res.location == f"/organization/{org.id}"

        page = client.get(res.location).data.decode()
        assert f"Added new organization with ID: {org.id}" in page

    def test_add_organization_conflict_warning_shows_on_new_organization(
        self, app, client, interface
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        data = {
            "name": "Conflict Org",
            "logo": "https://example.com/logo.png",
            "slug": "conflict-org",
            "organization_type": "Federal Government",
            "code_repo_url": "https://github.com/GSA",
            "code_repo_exempt": "y",
        }
        res = client.post("/organization/add", data=data, follow_redirects=True)

        org = interface.get_all_organizations()[0]
        assert res.request.path == f"/organization/{org.id}"
        assert (
            "Warning: Organization has both a repository URL and an exemption flag set."
            in res.data.decode()
        )

    def test_add_organization_save_failure_returns_to_add_form(
        self, app, client, interface, monkeypatch
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"
        monkeypatch.setattr(interface, "add_organization", lambda org_data: None)

        data = {
            "name": "Unsaved Org",
            "logo": "https://example.com/logo.png",
            "slug": "unsaved-org",
            "organization_type": "Federal Government",
        }
        res = client.post("/organization/add", data=data)

        assert res.status_code == 302
        assert res.location == "/organization/add"

        page = client.get(res.location).data.decode()
        assert "Failed to add organization." in page
        assert interface.get_all_organizations() == []

    def test_add_harvest_source_strips_string_fields(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "  Test Source  ",
            "url": "  https://example.com/datasets.json  ",
            "notification_emails": "  user@example.com  ,  other@example.com   ",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post("/harvest_source/add", data=form_data)

        assert res.status_code == 302
        sources = interface.get_all_harvest_sources()
        assert len(sources) == 1
        src = sources[0]
        assert src.name == "Test Source"
        assert src.url == "https://example.com/datasets.json"
        assert src.notification_emails == [
            "user@example.com",
            "other@example.com",
        ]

    def test_add_harvest_source_redirects_to_new_source(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "Redirect Source",
            "url": "https://example.com/redirect/data.json",
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post("/harvest_source/add", data=form_data)

        assert res.status_code == 302
        sources = interface.get_all_harvest_sources()
        assert len(sources) == 1
        assert res.headers["Location"] == f"/harvest_source/{sources[0].id}"

        follow = client.get(res.headers["Location"])
        assert follow.status_code == 200
        assert b"Redirect Source" in follow.data
        assert b"Added new harvest source with ID:" in follow.data

    def test_edit_harvest_source_description(
        self, app, client, interface, organization_data, source_data_dcatus
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        source_data_dcatus["description"] = "Original description"
        interface.add_harvest_source(source_data_dcatus)
        source_id = source_data_dcatus["id"]

        edit_page = client.get(f"/harvest_source/edit/{source_id}")
        assert edit_page.status_code == 200
        soup = BeautifulSoup(edit_page.data, "html.parser")
        assert (
            soup.select_one("textarea#description").text.lstrip("\r\n")
            == "Original description"
        )

        form_data = {
            "organization_id": organization_data["id"],
            "name": source_data_dcatus["name"],
            "description": "  Updated source description  ",
            "url": source_data_dcatus["url"],
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
            "send_report_email": "False",
        }
        response = client.post(f"/harvest_source/edit/{source_id}", data=form_data)
        assert response.status_code == 302
        assert interface.get_harvest_source(source_id).description == (
            "Updated source description"
        )

    def test_add_harvest_source_add_another_returns_to_form(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "First Of Many",
            "url": "https://example.com/first/data.json",
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
            "add_another": "1",
        }
        res = client.post("/harvest_source/add", data=form_data)

        assert res.status_code == 302
        assert res.headers["Location"] == (
            f"/harvest_source/add?organization_id={organization_data['id']}"
        )
        assert len(interface.get_all_harvest_sources()) == 1

        follow = client.get(res.headers["Location"])
        assert follow.status_code == 200
        assert b"Added new harvest source with ID:" in follow.data
        soup = BeautifulSoup(follow.data, "html.parser")
        selected = soup.select_one("select#organization_id option[selected]")
        assert selected["value"] == organization_data["id"]
        assert soup.select_one("input#name")["value"] == ""

    def test_add_harvest_source_ignores_unknown_organization_param(
        self, app, client, interface, organization_data
    ):
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        res = client.get("/harvest_source/add?organization_id=not-a-real-org")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        assert soup.select_one("select#organization_id option[selected]") is None

    def test_add_another_button_only_on_add_harvest_source(
        self, client, interface, organization_data, source_data_dcatus
    ):
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        add_page = client.get("/harvest_source/add")
        assert b'name="add_another"' in add_page.data

        edit_page = client.get(f"/harvest_source/edit/{source_data_dcatus['id']}")
        assert edit_page.status_code == 200
        assert b'name="add_another"' not in edit_page.data

        org_page = client.get("/organization/add")
        assert org_page.status_code == 200
        assert b'name="add_another"' not in org_page.data

    def test_add_harvest_source_source_type_options_match_enum(
        self, app, client, interface, organization_data
    ):
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        res = client.get("/harvest_source/add")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        source_type = soup.find("select", {"name": "source_type"})
        assert source_type is not None
        assert [option["value"] for option in source_type.find_all("option")] == (
            SOURCE_TYPE_VALUES
        )
        parent_url = soup.find("input", {"name": "collection_parent_url"})
        assert parent_url is not None
        parent_url_group = parent_url.find_parent(
            attrs={"data-collection-parent-url-group": True}
        )
        assert parent_url_group is not None
        assert parent_url_group.has_attr("hidden")

    def test_edit_harvest_source_waf_collection_shows_parent_url(
        self, app, client, interface, organization_data, source_data_waf_collection
    ):
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_collection)

        res = client.get(f"/harvest_source/edit/{source_data_waf_collection['id']}")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        parent_url = soup.find("input", {"name": "collection_parent_url"})
        assert parent_url is not None
        assert (
            parent_url["value"] == source_data_waf_collection["collection_parent_url"]
        )
        parent_url_group = parent_url.find_parent(
            attrs={"data-collection-parent-url-group": True}
        )
        assert parent_url_group is not None
        assert not parent_url_group.has_attr("hidden")

    def test_edit_harvest_source_document_clears_collection_parent_url(
        self, app, client, interface, organization_data, source_data_waf_collection
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_collection)

        form_data = {
            "organization_id": organization_data["id"],
            "name": source_data_waf_collection["name"],
            "url": "https://example.com/datasets.json",
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "iso19115_2",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post(
            f"/harvest_source/edit/{source_data_waf_collection['id']}",
            data=form_data,
        )

        assert res.status_code == 302
        source = interface.get_harvest_source(source_data_waf_collection["id"])
        assert source.source_type == "document"
        assert source.collection_parent_url is None

    def test_edit_harvest_source_duplicate_url_shows_friendly_error(
        self,
        app,
        client,
        interface,
        organization_data,
        source_data_dcatus,
        source_data_dcatus_2,
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        interface.add_harvest_source(source_data_dcatus_2)

        form_data = {
            "organization_id": organization_data["id"],
            "name": source_data_dcatus_2["name"],
            "url": source_data_dcatus["url"],
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post(
            f"/harvest_source/edit/{source_data_dcatus_2['id']}",
            data=form_data,
            follow_redirects=True,
        )

        assert res.status_code == 200
        assert b"already exists" in res.data

    def test_edit_harvest_source_keeping_same_url_does_not_flag_itself(
        self,
        app,
        client,
        interface,
        organization_data,
        source_data_dcatus,
        source_data_dcatus_2,
    ):
        """Editing a source without changing its URL must never flag it as a
        duplicate of itself, even though a different source also exists."""
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        interface.add_harvest_source(source_data_dcatus_2)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "Renamed Source",
            "url": source_data_dcatus["url"],
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post(
            f"/harvest_source/edit/{source_data_dcatus['id']}",
            data=form_data,
            follow_redirects=True,
        )

        assert res.status_code == 200
        assert b"already exists" not in res.data
        source = interface.get_harvest_source(source_data_dcatus["id"])
        assert source.name == "Renamed Source"

    def test_add_harvest_source_waf_collection(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "Test WAF Collection Source",
            "url": "https://example.com/waf/",
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "iso19115_2",
            "source_type": "waf-collection",
            "collection_parent_url": "https://example.com/parent.xml",
            "notification_frequency": "always",
        }
        res = client.post("/harvest_source/add", data=form_data)

        assert res.status_code == 302
        sources = interface.get_all_harvest_sources()
        assert len(sources) == 1
        assert sources[0].source_type == "waf-collection"
        assert sources[0].collection_parent_url == "https://example.com/parent.xml"

    def test_add_harvest_source_waf_collection_requires_parent_url(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "Test WAF Collection Source",
            "url": "https://example.com/waf/",
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "iso19115_2",
            "source_type": "waf-collection",
            "notification_frequency": "always",
        }
        res = client.post("/harvest_source/add", data=form_data, follow_redirects=True)

        assert res.status_code == 200
        assert b"Collection Parent URL is required" in res.data
        assert interface.get_all_harvest_sources() == []

    def test_add_harvest_source_duplicate_url(
        self, app, client, interface, organization_data, source_data_dcatus
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)

        form_data = {
            "organization_id": organization_data["id"],
            "name": "Duplicate URL Source",
            "url": source_data_dcatus["url"],
            "notification_emails": "user@example.com",
            "frequency": "daily",
            "schema_type": "dcatus1.1: federal",
            "source_type": "document",
            "notification_frequency": "always",
        }
        res = client.post("/harvest_source/add", data=form_data, follow_redirects=False)

        assert res.status_code == 302
        follow = client.get(res.headers["Location"], follow_redirects=True)
        assert follow.status_code == 200
        assert b"A harvest source with this URL already exists" in follow.data
        assert source_data_dcatus["id"].encode() in follow.data

        sources = interface.get_all_harvest_sources()
        assert len(sources) == 1

    def test_edit_organization_updates_all_fields(
        self, app, client, interface, organization_data
    ):
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        edit_response = client.get(f"/organization/edit/{organization_data['id']}")

        assert edit_response.status_code == 200
        assert b'name="name"' in edit_response.data
        assert b'name="logo"' in edit_response.data
        assert b'name="organization_type"' in edit_response.data
        assert b'name="description"' in edit_response.data
        assert b'name="slug"' in edit_response.data

        updated_data = {
            "name": "Updated Org",
            "logo": "https://example.com/newlogo.png",
            "organization_type": "City Government",
            "description": "New description",
            "slug": "updated-slug",
        }

        post_response = client.post(
            f"/organization/edit/{organization_data['id']}",
            data=updated_data,
        )

        assert post_response.status_code == 302

        org = interface.get_organization(organization_data["id"])
        assert org.name == "Updated Org"
        assert org.logo == "https://example.com/newlogo.png"
        assert org.organization_type == "City Government"
        assert org.description == "New description"
        assert org.slug == "updated-slug"

    def test_edit_organization_handles_aliases(
        self, app, client, interface, organization_data
    ):
        """aliases form field is formatted correctly"""
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        edit_response = client.get(f"/organization/edit/{organization_data['id']}")
        assert "testorg" in edit_response.text
        assert "['testorg']" not in edit_response.text

    def test_harvest_source_add_org_dropdown_is_sorted(self, app, client, interface):
        """
        Organization dropdown on /harvest_source/add is sorted A–Z by name.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        # Insert orgs intentionally out of alphabetical order
        orgs = [
            {
                "name": "Zebra Agency",
                "logo": "https://example.com/z.png",
                "slug": "zebra-agency",
                "organization_type": "Federal Government",
            },
            {
                "name": "apple Bureau",
                "logo": "https://example.com/a.png",
                "slug": "apple-bureau",
                "organization_type": "Federal Government",
            },
            {
                "name": "Mango Department",
                "logo": "https://example.com/m.png",
                "slug": "mango-department",
                "organization_type": "Federal Government",
            },
        ]
        for org in orgs:
            interface.add_organization(org)

        res = client.get("/harvest_source/add")
        assert res.status_code == 200

        soup = BeautifulSoup(res.data, "html.parser")
        select = soup.find("select", {"id": "organization_id"})
        assert select is not None, "organization_id <select> not found"

        option_labels = [opt.text.split(" - ")[0] for opt in select.find_all("option")]
        assert option_labels == sorted(option_labels, key=str.lower)

    def test_add_harvest_source_preselects_organization_from_query_string(
        self, client, interface, organization_data
    ):
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        interface.add_organization(organization_data)

        res = client.get(
            "/harvest_source/add",
            query_string={"organization_id": organization_data["id"]},
        )

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        selected = soup.select_one("select#organization_id option[selected]")
        assert selected is not None
        assert selected["value"] == organization_data["id"]


@pytest.mark.usefixtures("mock_opensearch")
class TestDatasetSlugForm:
    """
    Tests for DatasetSlugForm validation and the dataset slug-edit route.
    """

    def _setup_dataset(self, interface, fixtures_json):
        """
        Insert the minimal org/source/job/record/dataset chain into the DB.
        """
        org = fixtures_json["organization"][0]
        source = fixtures_json["source"][0]
        job = fixtures_json["job"][0]
        record = fixtures_json["record"][0]
        dataset = fixtures_json["dataset"][0]

        interface.add_organization(org)
        interface.add_harvest_source(source)
        interface.add_harvest_job(job)
        interface.add_harvest_record(record)
        interface.insert_dataset(dataset)

        return dataset

    def test_get_dataset_page_renders_form(self, app, client, interface, fixtures_json):
        """
        GET /dataset/<slug> renders the page with the slug form field.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        dataset = self._setup_dataset(interface, fixtures_json)
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        res = client.get(f"/dataset/{dataset['slug']}")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        # only one form
        form = soup.find("form")
        assert form is not None
        # only one input
        slug_input = form.find("input")
        assert slug_input is not None
        assert slug_input.attrs.get("name") == "slug"

    def test_get_dataset_page_links_to_catalog(
        self, client, interface, fixtures_json, monkeypatch
    ):
        """The dataset heading links to its public catalog page."""
        dataset = self._setup_dataset(interface, fixtures_json)
        monkeypatch.setattr(
            "app.main.pages.CATALOG_BASE_URL", "https://catalog.data.gov/"
        )

        res = client.get(f"/dataset/{dataset['slug']}")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        expected_url = f"https://catalog.data.gov/dataset/{dataset['slug']}"
        catalog_link = soup.find(
            "a",
            class_="usa-button--outline",
            href=expected_url,
        )
        assert catalog_link is not None
        assert "View on catalog" in catalog_link.get_text(" ", strip=True)
        assert catalog_link["target"] == "_blank"

    def test_get_dataset_page_does_not_link_to_catalog_when_base_url_is_empty(
        self, client, interface, fixtures_json, monkeypatch
    ):
        """The catalog button is hidden when no catalog base URL is configured."""
        dataset = self._setup_dataset(interface, fixtures_json)
        monkeypatch.setattr("app.main.pages.CATALOG_BASE_URL", "")

        res = client.get(f"/dataset/{dataset['slug']}")

        assert res.status_code == 200
        soup = BeautifulSoup(res.data, "html.parser")
        catalog_link = soup.find("a", class_="usa-button--outline")
        assert catalog_link is None

    def test_edit_slug_success(self, app, client, interface, fixtures_json):
        """
        A valid, unique slug POST updates the dataset and redirects.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        dataset = self._setup_dataset(interface, fixtures_json)

        res = client.post(
            f"/dataset/{dataset['slug']}",
            data={"slug": "brand-new-slug"},
        )

        assert res.status_code == 302
        assert "brand-new-slug" in res.headers["Location"]

        updated = interface.get_dataset_by_slug("brand-new-slug")
        assert updated is not None
        assert updated.id == dataset["id"]

    def test_edit_slug_strips_whitespace(self, app, client, interface, fixtures_json):
        """
        Whitespace around the submitted slug is stripped before saving.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        dataset = self._setup_dataset(interface, fixtures_json)

        res = client.post(
            f"/dataset/{dataset['slug']}",
            data={"slug": "  stripped-slug  "},
        )

        assert res.status_code == 302
        updated = interface.get_dataset_by_slug("stripped-slug")
        assert updated is not None

    def test_edit_slug_own_slug_allowed(self, app, client, interface, fixtures_json):
        """
        POSTing the dataset's existing slug is accepted and redirects cleanly.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        dataset = self._setup_dataset(interface, fixtures_json)
        original_slug = dataset["slug"]

        res = client.post(
            f"/dataset/{original_slug}",
            data={"slug": original_slug},
        )

        assert res.status_code == 302
        assert original_slug in res.headers["Location"]

    def test_edit_slug_duplicate_returns_422(
        self, app, client, interface, fixtures_json
    ):
        """
        A slug already owned by a different dataset returns 422 with an error.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        self._setup_dataset(interface, fixtures_json)

        # Insert a second dataset with a known slug to create a collision.
        second_dataset = fixtures_json["dataset"][1]
        interface.add_harvest_record(fixtures_json["record"][1])
        interface.insert_dataset(second_dataset)

        res = client.post(
            f"/dataset/{fixtures_json['dataset'][0]['slug']}",
            data={"slug": second_dataset["slug"]},
        )

        assert res.status_code == 422
        assert b"already in use" in res.data

    def test_edit_slug_invalid_chars_returns_422(
        self, app, client, interface, fixtures_json
    ):
        """
        A slug containing invalid characters returns 422 with a validation error.
        """
        app.config.update({"WTF_CSRF_ENABLED": False})
        with client.session_transaction() as sess:
            sess["user"] = "tester@gsa.gov"

        dataset = self._setup_dataset(interface, fixtures_json)

        res = client.post(
            f"/dataset/{dataset['slug']}",
            data={"slug": "Invalid_Slug!"},
        )

        assert res.status_code == 422
        assert b"lowercase" in res.data
