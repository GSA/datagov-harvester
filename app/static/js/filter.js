document.addEventListener("DOMContentLoaded", () => {
  const searchInput = document.getElementById("icon-filter");
  if (!searchInput) return;

  const rows = document.querySelectorAll("[data-meta]");
  const groups = document.querySelectorAll("[data-filter-group]");
  const clearButton = document.getElementById("source-list-clear-filters");
  const emptyMessage = document.getElementById("source-list-empty");
  const countContainer = document.getElementById("component-count");
  const filterPanel = document.getElementById("source-list-filters");

  if (filterPanel) {
    const compactLayout = window.matchMedia("(max-width: 64rem)");
    const syncFilterPanel = () => {
      filterPanel.open = !compactLayout.matches;
    };
    compactLayout.addEventListener("change", syncFilterPanel);
    syncFilterPanel();
  }

  const tooltipTriggers = document.querySelectorAll(".source-list-description-trigger");
  tooltipTriggers.forEach((trigger) => {
    const name = trigger.closest(".source-list-name");
    name.addEventListener("mouseleave", () => {
      if (document.activeElement !== trigger) {
        name.classList.remove("source-list-name--tooltip-dismissed");
      }
    });
    trigger.addEventListener("blur", () => {
      if (!name.matches(":hover")) {
        name.classList.remove("source-list-name--tooltip-dismissed");
      }
    });
  });
  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape") return;
    tooltipTriggers.forEach((trigger) => {
      if (getComputedStyle(trigger.nextElementSibling).display !== "none") {
        trigger.closest(".source-list-name").classList.add("source-list-name--tooltip-dismissed");
      }
    });
  });

  function applyFilters() {
    const search = searchInput.value.trim().toLowerCase();
    const selected = Array.from(groups, (group) => ({
      field: group.dataset.filterGroup,
      values: Array.from(group.querySelectorAll("input:checked"), (input) => input.value),
    }));
    const facetCounts = selected.map(() => new Map());
    let count = 0;

    rows.forEach((row) => {
      const matchesSearch = row.dataset.meta.toLowerCase().includes(search);
      const values = selected.map(({ field }) =>
        row.getAttribute(`data-${field.replaceAll("_", "-")}`)
      );
      const matchesGroups = selected.map(
        ({ values: checked }, index) =>
          checked.length === 0 || checked.includes(values[index])
      );
      const visible = matchesSearch && matchesGroups.every(Boolean);
      row.classList.toggle("display-none", !visible);
      if (visible) count += 1;

      // Count each group's options against search and the other groups.
      if (matchesSearch) {
        facetCounts.forEach((counts, index) => {
          if (matchesGroups.every((matches, other) => other === index || matches)) {
            const value = values[index];
            counts.set(value, (counts.get(value) || 0) + 1);
          }
        });
      }
    });

    groups.forEach((group, index) => {
      const selectedValue = selected[index].values[0];
      group.querySelectorAll(".source-list-filters__option").forEach((option) => {
        const value = option.querySelector("input").value;
        option.querySelector(".source-list-filters__count").textContent =
          selected[index].values.length > 0 && value !== selectedValue
            ? 0
            : facetCounts[index].get(value) || 0;
      });
    });

    const noun = searchInput.dataset.noun || "source";
    const strongCount = document.createElement("strong");
    strongCount.textContent = count;
    countContainer.replaceChildren(
      strongCount,
      document.createTextNode(` ${count === 1 ? noun : noun + "s"} found`)
    );

    if (clearButton) {
      clearButton.disabled = !search && selected.every(({ values }) => values.length === 0);
    }
    if (emptyMessage) {
      emptyMessage.classList.toggle("display-none", count !== 0);
    }
  }

  searchInput.addEventListener("input", applyFilters);
  const searchForm = searchInput.closest("form");
  if (searchForm) {
    searchForm.addEventListener("submit", (event) => {
      event.preventDefault();
      applyFilters();
    });
  }
  groups.forEach((group) => {
    group.addEventListener("change", (event) => {
      if (event.target.checked) {
        group.querySelectorAll("input:checked").forEach((input) => {
          if (input !== event.target) input.checked = false;
        });
      }
      applyFilters();
    });
  });
  if (clearButton) {
    clearButton.addEventListener("click", () => {
      searchInput.value = "";
      groups.forEach((group) => {
        group.querySelectorAll("input:checked").forEach((input) => {
          input.checked = false;
        });
      });
      applyFilters();
    });
  }
});
