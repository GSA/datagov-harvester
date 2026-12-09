import os
import re
import time
from uuid import uuid4

import pytest
from playwright.sync_api import expect

api_token = os.getenv("HARVEST_API_TOKEN")


@pytest.fixture()
def apage(authed_page):
    authed_page.goto("")
    yield authed_page


@pytest.fixture()
def apage_with_org(apage):
    suffix = uuid4().hex[:8]
    org_name = f"Test Org New {suffix}"
    org_slug = f"test-org-new-{suffix}"

    apage.get_by_role("link", name="Organizations").click()
    apage.get_by_role("link", name="Add Organization").click()
    apage.get_by_role("textbox", name="Name").click()
    apage.get_by_role("textbox", name="Name").fill(org_name)
    apage.get_by_role("textbox", name="Slug").click()
    apage.get_by_role("textbox", name="Slug").fill(org_slug)
    apage.get_by_role("textbox", name="Logo").click()
    apage.get_by_role("textbox", name="Logo").fill("https://example.com/logo.png")
    apage.locator("select#organization_type").select_option("Federal Government")
    apage.get_by_role("button", name="Submit").click()
    yield apage
    apage.get_by_role("link", name="Organizations").click()
    apage.get_by_role("link", name=org_name).click()
    apage.once("dialog", lambda dialog: dialog.accept())
    apage.get_by_role("button", name=re.compile(r"^Delete\b", re.IGNORECASE)).click()


class TestHarvestCreateAndDestroy:
    def test_can_create_and_destroy_new_org(self, apage):
        suffix = uuid4().hex[:8]
        org_name = f"Test Org New {suffix}"
        org_slug = f"test-org-new-{suffix}"

        apage.get_by_role("link", name="Organizations").click()
        apage.get_by_role("link", name="Add Organization").click()
        apage.get_by_role("textbox", name="Name").click()
        apage.get_by_role("textbox", name="Name").fill(org_name)
        apage.get_by_role("textbox", name="Slug").click()
        apage.get_by_role("textbox", name="Slug").fill(org_slug)
        apage.get_by_role("textbox", name="Logo").click()
        apage.get_by_role("textbox", name="Logo").fill("https://example.com/logo.png")
        apage.locator("select#organization_type").select_option("Federal Government")
        apage.get_by_role("button", name="Submit").click()
        expect(apage.locator(".usa-alert--success")).to_contain_text(
            ["Added new organization"]
        )

        apage.get_by_role("link", name="Organizations").click()
        apage.get_by_role("link", name=org_name).click()
        apage.once("dialog", lambda dialog: dialog.accept())
        apage.get_by_role(
            "button", name=re.compile(r"^Delete\b", re.IGNORECASE)
        ).click()
        expect(apage.locator(".usa-alert--success")).to_contain_text(
            ["Deleted organization with ID:"]
        )

    def test_can_create_and_destroy_new_harvest_source(self, apage_with_org):
        suffix = uuid4().hex[:8]
        source_name = f"Test Source New {suffix}"

        apage_with_org.get_by_role("link", name="Harvest Sources").click()
        apage_with_org.get_by_role("link", name="Add Harvest Source").click()
        apage_with_org.get_by_role("textbox", name="Name").click()
        apage_with_org.get_by_role("textbox", name="Name").fill(source_name)
        apage_with_org.get_by_role("textbox", name="Name").press("Tab")
        apage_with_org.get_by_role("textbox", name="URL").fill(
            f"https://harvestsourceurl.gov/{suffix}/data.json"
        )
        apage_with_org.get_by_role("textbox", name="URL").press("Tab")
        apage_with_org.get_by_role("textbox", name="Notification emails").fill(
            "a@a.com"
        )
        apage_with_org.get_by_role("textbox", name="Notification emails").press("Tab")
        apage_with_org.get_by_label("Frequency", exact=True).press("Tab")
        apage_with_org.get_by_role("button", name="Submit").click()
        expect(apage_with_org.locator(".usa-alert--success")).to_contain_text(
            ["Added new harvest source with ID:"]
        )
        expect(
            apage_with_org.get_by_role("heading", name=source_name, level=1)
        ).to_be_visible()

        apage_with_org.get_by_role("button", name="Edit", exact=True).click()
        assert apage_with_org.locator("#name").get_attribute("readonly") is not None

        apage_with_org.get_by_role("link", name="Harvest Sources").click()

        apage_with_org.get_by_role("link", name=source_name).click()
        apage_with_org.once("dialog", lambda dialog: dialog.accept())
        apage_with_org.get_by_role("button", name=re.compile(r"^Archive\b")).click()
        expect(apage_with_org.locator(".usa-alert--success")).to_contain_text(
            ["Archived harvest source with ID"]
        )
        # Archive happens in background; wait for it to complete by checking that
        # the source no longer appears in the non-archived list
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            apage_with_org.goto("/harvest_source_list/")
            # If archived, source won't appear (include_archived=False default)
            if apage_with_org.get_by_role("link", name=source_name).count() == 0:
                break
            time.sleep(0.25)
        else:
            raise AssertionError(
                f"Harvest source {source_name!r} was not archived within 60s"
            )
