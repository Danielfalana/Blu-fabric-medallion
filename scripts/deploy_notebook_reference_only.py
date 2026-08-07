"""
Create (or update) a Fabric Notebook item from a local .py file WITHOUT running it.

Reuses deploy_and_run_notebook.py's build_ipynb()/create_or_get_notebook() but
deliberately skips the run step - for reference-only notebooks (filenames prefixed
_reference_) that exist purely so their source is visible from inside the Fabric
workspace/task flow and are known in advance to be unable to execute successfully
there (e.g. they need network access to the developer's local machine/on-premises
database, which Fabric's cloud compute cannot reach).

Usage: python deploy_notebook_reference_only.py <local_py_path> <notebook_display_name>
"""
import sys

sys.path.insert(0, "scripts")
from deploy_and_run_notebook import build_ipynb, create_or_get_notebook  # noqa: E402
from fabric_create_item import get_fabric_token  # noqa: E402


def main():
    if len(sys.argv) != 3:
        print("Usage: python deploy_notebook_reference_only.py <local_py_path> <notebook_display_name>")
        sys.exit(1)
    py_path, name = sys.argv[1], sys.argv[2]

    with open(py_path, encoding="utf-8") as f:
        py_source = f.read()

    ipynb = build_ipynb(py_source)
    token = get_fabric_token()
    item_id = create_or_get_notebook(name, ipynb, token)
    print(f"Notebook item ID: {item_id} (created/updated only - NOT run)")


if __name__ == "__main__":
    main()
