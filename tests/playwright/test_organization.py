import re

import pytest
from playwright.sync_api import expect


@pytest.fixture()
def upage(unauthed_page):
    unauthed_page.goto("/organization/d925f84d-955b-4cb7-812f-dcfd6681a18f")
    yield unauthed_page


@pytest.fixture()
def apage(authed_page):
    authed_page.goto("/organization/d925f84d-955b-4cb7-812f-dcfd6681a18f")
    yield authed_page


class TestOrganizationUnauthed:
    def test_config_table_properties(self, upage):
        # Check key properties (excluding Code repo exempt due to whitespace)
        table = upage.locator(".organization-config-properties table")
        expect(table).to_contain_text("Name")
        expect(table).to_contain_text("Test Org")
        expect(table).to_contain_text("Logo")
        expect(table).to_contain_text("https://example.com/fixture-org-logo.png")
        expect(table).to_contain_text("Description")
        expect(table).to_contain_text("Fixture org description")
        expect(table).to_contain_text("Slug")
        expect(table).to_contain_text("fixture-org")
        expect(table).to_contain_text("Organization type")
        expect(table).to_contain_text("Federal Government")
        expect(table).to_contain_text("Code repo URL")
        expect(table).to_contain_text("Aliases")
        expect(table).to_contain_text("testorg")
        expect(table).to_contain_text("ID")
        expect(table).to_contain_text("d925f84d-955b-4cb7-812f-dcfd6681a18f")
        expect(table).to_contain_text("Source count")
        # Source count is 2 (excludes archived sources by default)
        expect(table).to_contain_text("2")

    def test_harvest_source_table(self, upage):
        # Should show only non-archived sources (2 sources)
        expect(
            upage.locator(".organization-harvest-source-list table.usa-table tbody tr")
        ).to_have_count(2)
        # Check that both expected sources are present
        table = upage.locator(".organization-harvest-source-list table.usa-table")
        expect(table).to_contain_text("Test Source")
        expect(table).to_contain_text("Test ISO19115 source")
        expect(table).to_contain_text("document")
        expect(table).to_contain_text("waf")
        expect(table).to_contain_text("daily")
        expect(table).to_contain_text("http://localhost:80/dcatus/dcatus.json")
        expect(table).to_contain_text("http://localhost:80/waf")
        # Locate the anchor tag by its href attribute
        source_link = upage.locator('a[href="http://localhost:80/dcatus/dcatus.json"]')

        # Verify the link exists and has target="_blank"
        expect(source_link).to_be_visible()
        expect(source_link).to_have_attribute("target", "_blank")
        expect(source_link).to_have_text("http://localhost:80/dcatus/dcatus.json")

    def test_cant_perform_actions(self, upage):
        expect(
            upage.locator(".organization-config-actions ul li button")
        ).to_have_count(0)
        expect(upage.get_by_role("link", name="Add Harvest Source")).to_have_count(0)


class TestOrganizationAuthed:
    def test_can_add_harvest_source_for_organization(self, apage):
        add_source = apage.get_by_role("link", name="Add Harvest Source")
        expect(add_source).to_be_visible()
        expect(add_source).to_have_attribute(
            "href",
            "/harvest_source/add?organization_id=d925f84d-955b-4cb7-812f-dcfd6681a18f",
        )
        add_source.click()
        expect(apage.locator("select#organization_id")).to_have_value(
            "d925f84d-955b-4cb7-812f-dcfd6681a18f"
        )

    def test_can_perform_actions(self, apage):
        actions = apage.locator(".organization-config-actions")
        expect(actions.get_by_role("button", name="Edit", exact=True)).to_be_visible()
        expect(
            actions.get_by_role("button", name=re.compile(r"^Delete\b"))
        ).to_be_visible()

    def test_cant_delete_org_with_harvest_sources(self, apage):
        apage.once("dialog", lambda dialog: dialog.accept())
        apage.get_by_role("button", name=re.compile(r"^Delete\b")).click()
        # ruff: noqa: E501
        expect(apage.locator(".usa-alert--error")).to_contain_text(
            [
                "Failed: 3 harvest sources in the organization, please delete those first."
            ]
        )

    def test_contains_notification_emails(self, apage):
        expect(
            apage.locator(".organization-harvest-source-list table.usa-table thead tr")
        ).to_contain_text("Notification Emails")
        expect(
            apage.locator(".organization-harvest-source-list table.usa-table tbody tr")
            .filter(has_text="Test Source")
            .first
        ).to_contain_text("email@example.com")


class TestOrganizationCodeRepoFields:
    """Test code repository URL and exemption fields in organization forms."""

    def test_add_form_has_code_repo_fields(self, authed_page):
        """Test that add organization form includes code repo fields."""
        authed_page.goto("/organization/add")

        # Check code_repo_url field exists
        code_repo_url_field = authed_page.locator("input#code_repo_url")
        expect(code_repo_url_field).to_be_visible()

        # Check code_repo_exempt checkbox exists
        code_repo_exempt_field = authed_page.locator("input#code_repo_exempt")
        expect(code_repo_exempt_field).to_be_visible()
        expect(code_repo_exempt_field).to_have_attribute("type", "checkbox")

        # Check label exists
        exempt_label = authed_page.locator('label[for="code_repo_exempt"]')
        expect(exempt_label).to_contain_text("OMB-approved exemption")

    def test_add_organization_with_invalid_url(self, authed_page):
        """Test that invalid URL protocol shows error."""
        authed_page.goto("/organization/add")

        # Fill in required fields
        authed_page.locator("input#name").fill("Test Org Invalid URL")
        authed_page.locator("input#slug").fill("test-org-invalid-url")
        authed_page.locator("input#logo").fill("https://example.com/logo.png")
        authed_page.locator("select#organization_type").select_option(
            "Federal Government"
        )
        authed_page.locator("input#code_repo_url").fill("ftp://github.com/test")

        # Submit form
        authed_page.get_by_role("button", name="Submit").click()

        # Should stay on form with error message
        expect(authed_page).to_have_url("/organization/add")
        expect(authed_page.locator(".usa-alert--error")).to_contain_text(
            "URL must start with http"
        )

        # Form fields should retain values
        expect(authed_page.locator("input#name")).to_have_value("Test Org Invalid URL")
        expect(authed_page.locator("input#slug")).to_have_value("test-org-invalid-url")

    def test_add_organization_with_conflict_shows_warning(self, authed_page):
        """Test that setting both URL and exempt flag shows warning but allows submission."""
        authed_page.goto("/organization/add")

        # Fill in required fields
        authed_page.locator("input#name").fill("Test Org Conflict")
        authed_page.locator("input#slug").fill("test-org-conflict")
        authed_page.locator("input#logo").fill("https://example.com/logo.png")
        authed_page.locator("select#organization_type").select_option(
            "Federal Government"
        )
        authed_page.locator("input#code_repo_url").fill("https://github.com/test")

        # Check the exempt checkbox - use evaluate to click it directly
        authed_page.locator("input#code_repo_exempt").evaluate("el => el.click()")

        # Submit form
        authed_page.get_by_role("button", name="Submit").click()

        # Should redirect to organization list (form submitted successfully)
        expect(authed_page).to_have_url("/organization_list/")

        # Should show a warning flash message
        expect(
            authed_page.locator(".usa-alert--warning").filter(
                has_text="both a repository URL and an exemption"
            )
        ).to_be_visible()

    def test_edit_form_has_code_repo_fields(self, apage):
        """Test that edit form has code repo fields."""
        # Navigate directly to edit page for fixture org
        apage.goto("/organization/edit/d925f84d-955b-4cb7-812f-dcfd6681a18f")

        # Check that code repo fields exist in the form
        expect(apage.locator("input#code_repo_url")).to_be_visible()
        expect(apage.locator("input#code_repo_exempt")).to_be_visible()

    def test_detail_page_displays_code_repo_fields(self, upage):
        """Test that organization detail page shows code repo fields."""
        # Verify the config table includes Code repo URL and Code repo exempt fields
        expect(upage.locator(".organization-config-properties table")).to_contain_text(
            "Code repo URL"
        )
        expect(upage.locator(".organization-config-properties table")).to_contain_text(
            "Code repo exempt"
        )
