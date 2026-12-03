"""Metrics pagination runs against the seeded app data (make load-test-data),
which has more than one page of both completed jobs and job errors."""

import re

import pytest
from playwright.sync_api import expect


@pytest.fixture()
def metrics_page(unauthed_page):
    unauthed_page.goto("/metrics/")
    yield unauthed_page


def page_link(page, section_id, number):
    return page.locator(section_id).get_by_role(
        "link", name=f"Page {number}", exact=True
    )


def expect_current_page(page, section_id, number):
    expect(page_link(page, section_id, number)).to_have_attribute(
        "aria-current", "page"
    )


JOBS = "#paginated__harvest-jobs"
ERRORS = "#paginated__harvest-errors"


def test_pagination_updates_url(metrics_page):
    page_link(metrics_page, JOBS, 2).click()

    expect(metrics_page).to_have_url(re.compile(r"/metrics/\?jobs_page=2$"))
    expect_current_page(metrics_page, JOBS, 2)


def test_pagination_url_is_bookmarkable(unauthed_page):
    unauthed_page.goto("/metrics/?jobs_page=2&errors_page=2")

    expect_current_page(unauthed_page, JOBS, 2)
    expect_current_page(unauthed_page, ERRORS, 2)


def test_pagination_back_button_works(metrics_page):
    page_link(metrics_page, JOBS, 2).click()
    expect(metrics_page).to_have_url(re.compile(r"jobs_page=2"))

    metrics_page.go_back()

    expect(metrics_page).to_have_url(re.compile(r"/metrics/$"))
    expect_current_page(metrics_page, JOBS, 1)


def test_independent_pagination_sections(metrics_page):
    page_link(metrics_page, JOBS, 2).click()
    expect(metrics_page).to_have_url(re.compile(r"jobs_page=2"))

    page_link(metrics_page, ERRORS, 2).click()

    expect(metrics_page).to_have_url(re.compile(r"jobs_page=2&errors_page=2$"))
    expect_current_page(metrics_page, JOBS, 2)
    expect_current_page(metrics_page, ERRORS, 2)
