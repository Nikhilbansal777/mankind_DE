import json
import os
import subprocess
from datetime import datetime
from zoneinfo import ZoneInfo


TIMEZONE = ZoneInfo("America/Los_Angeles")
PLAN = [
    {
        "head": "feature/redshift-day-1-dimensions",
        "parent": "feature/redshift-schema-and-load-commit",
        "title": "Add Redshift dimension table schemas",
        "body": (
            "## Summary\n"
            "- Add the month and product dimension table definitions.\n"
            "- This stacked PR contains only the two dimension schema files and depends on #20.\n\n"
            "## Validation\n"
            "- SQL file checks and whitespace validation passed.\n"
            "- Redshift execution was not run."
        ),
    },
    {
        "head": "feature/redshift-day-2-fact-schema",
        "parent": "feature/redshift-day-1-dimensions",
        "title": "Add monthly sales fact table schema",
        "body": (
            "## Summary\n"
            "- Add the monthly product sales fact table definition.\n"
            "- This PR depends on the dimension schema PR.\n\n"
            "## Validation\n"
            "- SQL file and whitespace validation passed.\n"
            "- Redshift execution was not run."
        ),
    },
    {
        "head": "feature/redshift-day-3-monthly-report",
        "parent": "feature/redshift-day-2-fact-schema",
        "title": "Add monthly product sales report",
        "body": (
            "## Summary\n"
            "- Add the monthly product sales report query.\n"
            "- This PR depends on the fact table schema PR.\n\n"
            "## Validation\n"
            "- SQL file and whitespace validation passed.\n"
            "- Redshift execution was not run."
        ),
    },
    {
        "head": "feature/redshift-day-4-reports",
        "parent": "feature/redshift-day-3-monthly-report",
        "title": "Add top product and category reports",
        "body": (
            "## Summary\n"
            "- Add the latest-month top-products query.\n"
            "- Add category performance by month.\n"
            "- This PR depends on the monthly sales report PR.\n\n"
            "## Validation\n"
            "- SQL file and whitespace validation passed.\n"
            "- Redshift execution was not run."
        ),
    },
    {
        "head": "feature/redshift-day-5-run-guide",
        "parent": "feature/redshift-day-4-reports",
        "title": "Document Redshift sales analytics scripts",
        "body": (
            "## Summary\n"
            "- Add the Redshift sales analytics run guide.\n"
            "- This PR depends on the report queries PR.\n\n"
            "## Validation\n"
            "- Documentation and whitespace validation passed."
        ),
    },
]


def gh_json(*args: str) -> list[dict[str, object]]:
    result = subprocess.run(
        ["gh", *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def main() -> None:
    repository = os.environ["GITHUB_REPOSITORY"]
    today = datetime.now(TIMEZONE).date()
    existing_by_head: dict[str, list[dict[str, object]]] = {}

    for item in PLAN:
        head = item["head"]
        prs = gh_json(
            "pr",
            "list",
            "--repo",
            repository,
            "--state",
            "all",
            "--head",
            head,
            "--json",
            "number,state,createdAt",
        )
        existing_by_head[head] = prs
        if any(
            datetime.fromisoformat(str(pr["createdAt"]).replace("Z", "+00:00"))
            .astimezone(TIMEZONE)
            .date()
            == today
            for pr in prs
        ):
            print(f"A Redshift PR was already created today ({today}); nothing to do.")
            return

    next_item = next(
        (
            item
            for item in PLAN
            if not existing_by_head[item["head"]]
        ),
        None,
    )
    if next_item is None:
        print("All planned Redshift PRs already exist.")
        return

    parent_prs = gh_json(
        "pr",
        "list",
        "--repo",
        repository,
        "--state",
        "all",
        "--head",
        next_item["parent"],
        "--json",
        "number,state",
        "--limit",
        "100",
    )
    if not parent_prs:
        raise RuntimeError(f"No parent PR found for {next_item['parent']}.")

    parent_state = parent_prs[0]["state"]
    if parent_state == "MERGED":
        base = "main"
    elif parent_state == "OPEN":
        base = next_item["parent"]
    else:
        raise RuntimeError(
            f"Parent PR for {next_item['parent']} is closed but not merged."
        )

    subprocess.run(
        [
            "gh",
            "pr",
            "create",
            "--repo",
            repository,
            "--base",
            base,
            "--head",
            next_item["head"],
            "--title",
            next_item["title"],
            "--body",
            next_item["body"],
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
