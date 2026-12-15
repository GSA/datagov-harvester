import pytest
from playwright.sync_api import expect


@pytest.fixture()
def upage(unauthed_page):
    unauthed_page.goto("/harvest_source_list")
    yield unauthed_page


@pytest.fixture()
def apage(authed_page):
    authed_page.goto("/harvest_source_list")
    yield authed_page


class TestHarvestSourceListUnauthed:
    def test_has_correct_page_title(self, upage):
        expect(upage).to_have_title("Harvest Source List")

    def test_can_see_source_list(self, upage):
        # Should show only non-archived sources (2 sources)
        expect(upage.locator("table.usa-table tbody tr")).to_have_count(2)
        expect(upage.locator("table.usa-table tbody tr th[scope='row']")).to_have_text(
            [
                "Test ISO19115 source",
                "Test Source",
            ]
        )

    def test_cant_add_source(self, upage):
        expect(upage.locator("text=Add Harvest Source")).to_have_count(0)

    def test_missing_description_has_no_tooltip(self, upage):
        row = upage.locator("table.usa-table tbody tr").first
        expect(row.locator('[role="tooltip"]')).to_have_count(0)
        expect(row.locator(".source-list-description-indicator")).to_have_count(0)
        row.locator('th[scope="row"] a').hover()
        expect(row.locator('[role="tooltip"]')).to_have_count(0)

    def test_filters_collapse_before_the_table_gets_narrow(self, upage):
        panel = upage.locator("#source-list-filters")
        toggle = panel.locator("summary")
        content = panel.locator(".source-list-filters__content")
        rows = upage.locator("table.usa-table tbody tr:visible")

        upage.set_viewport_size({"width": 1000, "height": 900})
        expect(toggle).to_be_visible()
        expect(toggle).to_contain_text("Show filters")
        expect(content).to_be_hidden()
        expect(rows).to_have_count(2)

        toggle.click()
        expect(content).to_be_visible()
        panel.locator('[data-filter-group="source_type"] input[value="waf"]').check()
        expect(rows).to_have_count(1)
        toggle.click()
        expect(content).to_be_hidden()
        expect(rows).to_have_count(1)

        upage.set_viewport_size({"width": 1100, "height": 900})
        expect(toggle).to_be_hidden()
        expect(content).to_be_visible()
        expect(rows).to_have_count(1)

    def test_filters_combine_with_search_and_can_be_cleared(self, upage):
        upage.set_viewport_size({"width": 1800, "height": 900})
        rows = upage.locator("table.usa-table tbody tr:visible")

        def facet_count(group, value):
            return upage.locator(
                f'[data-filter-group="{group}"] '
                f'.source-list-filters__option:has(input[value="{value}"]) '
                ".source-list-filters__count"
            )

        expect(rows).to_have_count(2)
        expect(facet_count("schema_type", "dcatus1.1: federal")).to_have_text("1")
        expect(facet_count("organization_type", "Federal Government")).to_have_text("2")

        organization_type_group = upage.locator(
            '[data-filter-group="organization_type"]'
        )
        federal = organization_type_group.locator('input[value="Federal Government"]')
        federal.check()
        expect(rows).to_have_count(2)
        federal.uncheck()
        expect(organization_type_group.locator("input:checked")).to_have_count(0)

        upage.locator('[data-filter-group="source_type"] input[value="waf"]').check()
        expect(rows).to_have_count(1)
        expect(rows.first).to_contain_text("Test ISO19115 source")
        expect(facet_count("schema_type", "dcatus1.1: federal")).to_have_text("0")
        expect(facet_count("schema_type", "iso19115_1")).to_have_text("1")
        expect(facet_count("frequency", "daily")).to_have_text("1")
        expect(facet_count("source_type", "document")).to_have_text("0")

        source_type_group = upage.locator('[data-filter-group="source_type"]')
        source_type_group.locator('input[value="document"]').check()
        expect(source_type_group.locator("input:checked")).to_have_count(1)
        expect(rows.first).to_contain_text("Test Source")
        expect(facet_count("source_type", "waf")).to_have_text("0")
        upage.locator('[data-filter-group="source_type"] input[value="waf"]').check()
        source_type_group.locator('input[value="waf"]').uncheck()
        expect(source_type_group.locator("input:checked")).to_have_count(0)
        expect(rows).to_have_count(2)
        expect(facet_count("source_type", "document")).to_have_text("1")
        source_type_group.locator('input[value="waf"]').check()

        upage.locator(
            '[data-filter-group="schema_type"] input[value="dcatus1.1: federal"]'
        ).check()
        expect(rows).to_have_count(0)
        expect(upage.locator("#source-list-empty")).to_be_visible()
        expect(facet_count("frequency", "daily")).to_have_text("0")

        upage.locator("#source-list-clear-filters").click()
        expect(rows).to_have_count(2)
        expect(upage.locator("#source-list-empty")).to_be_hidden()
        expect(facet_count("schema_type", "dcatus1.1: federal")).to_have_text("1")

        upage.locator("#icon-filter").fill("ISO19115")
        expect(rows).to_have_count(1)
        expect(facet_count("source_type", "document")).to_have_text("0")
        upage.locator('[data-filter-group="frequency"] input[value="daily"]').check()
        expect(rows).to_have_count(1)
        upage.locator("#source-list-clear-filters").click()
        expect(rows).to_have_count(2)
        expect(upage.locator("#icon-filter")).to_have_value("")


class TestHarvestSourceListAuthed:
    def test_can_add_source(self, apage):
        expect(apage.locator("text=Add Harvest Source")).to_have_count(1)
