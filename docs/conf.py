# SPDX-FileCopyrightText: 2021-2026 Constantine Evans <qslib@mb.costi.net>
#
# SPDX-License-Identifier: EUPL-1.2

from qslib.version import __version__

project = "qslib"
author = "Constantine Evans"
copyright = "2021-2026, Constantine Evans"
version = __version__
release = __version__

extensions = [
    "myst_parser",
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "sphinx_click",
]

root_doc = "index"
source_suffix = {
    ".rst": "restructuredtext",
    ".md": "markdown",
}
exclude_patterns = ["_build", "api", "CLA-individual.md"]

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "numpy": ("https://numpy.org/doc/stable", None),
    "pandas": ("https://pandas.pydata.org/docs", None),
    "polars": ("https://docs.pola.rs/api/python/stable", None),
    "matplotlib": ("https://matplotlib.org/stable", None),
    "pint": ("https://pint.readthedocs.io/en/stable", None),
    "attrs": ("https://www.attrs.org/en/stable", None),
    "altair": ("https://altair-viz.github.io", None),
    "kithairon": ("https://kithairon.readthedocs.io/en/latest", None),
}

# Private helpers and type variables that appear in signatures.
nitpick_ignore = [
    ("py:class", "qslib.scpi_commands.T"),
    ("py:class", "qslib.protocol._NumOrRefIndexer"),
    ("py:class", "qslib.plate_setup._SampleWellsView"),
]

napoleon_preprocess_types = True
napoleon_type_aliases = {
    "callable": ":term:`callable`",
    "sequence": ":term:`sequence`",
    "mapping": ":term:`mapping`",
    "iterable": ":term:`iterable`",
    "iterator": ":term:`iterator`",
}

html_theme = "alabaster"
html_baseurl = "https://docs.costi.net/qslib/"
html_theme_options = {"sidebar_width": "200px", "page_width": "100%"}
html_static_path = ["_static"]
html_css_files = ["custom.css"]


# Names that appear in annotations and docstrings, and where the other
# projects' inventories list them.  Polars lists only the reference pages
# for its main classes, not the classes themselves.
_external_names = {
    "pd.DataFrame": "pandas.DataFrame",
    "pd.Dataframe": "pandas.DataFrame",
    "pl.DataFrame": "polars:reference/dataframe/index",
    "pl.LazyFrame": "polars:reference/lazyframe/index",
    "pl.Expr": "polars:reference/expressions/index",
    "polars.dataframe.frame.DataFrame": "polars:reference/dataframe/index",
    "polars.lazyframe.frame.LazyFrame": "polars:reference/lazyframe/index",
    "polars.expr.expr.Expr": "polars:reference/expressions/index",
    "Axes": "matplotlib.axes.Axes",
    "Line2D": "matplotlib.lines.Line2D",
    "plt.Axes": "matplotlib.axes.Axes",
    "plt.Line2D": "matplotlib.lines.Line2D",
    "pint.registry.Quantity": "pint.Quantity",
    "Path": "pathlib.Path",
}


_documented: dict[int, str] = {}


def _documented_objects(env):
    """Map each documented object's id to the name it is documented under."""
    import importlib

    cache = _documented
    if cache:
        return cache
    for name, entry in env.get_domain("py").objects.items():
        if entry.objtype not in ("class", "exception", "function", "data"):
            continue
        parts = name.split(".")
        for i in range(len(parts) - 1, 0, -1):
            try:
                obj = importlib.import_module(".".join(parts[:i]))
            except ImportError:
                continue
            try:
                for attr in parts[i:]:
                    obj = getattr(obj, attr)
            except AttributeError:
                break
            cache.setdefault(id(obj), name)
            break
    return cache


def _documented_name(env, target: str, module: str | None) -> str | None:
    """Find where an object reached by another name is documented.

    The narrative pages refer to objects as qslib re-exports them (for
    example ``qslib.Stage.stepped_ramp``), while the API reference documents
    them in their defining modules (``qslib.protocol.Stage.stepped_ramp``).
    Annotations similarly name classes defined in Rust as ``qslib._qslib.X``.
    """
    import importlib

    documented = _documented_objects(env)
    names = [target]
    if module and not target.startswith(module + "."):
        names.insert(0, f"{module}.{target}")
    if not target.startswith("qslib."):
        names.append(f"qslib.{target}")
    for name in names:
        parts = name.split(".")
        for i in range(len(parts) - 1, 0, -1):
            try:
                obj = importlib.import_module(".".join(parts[:i]))
            except ImportError:
                continue
            found = None
            for j in range(i, len(parts)):
                if not hasattr(obj, parts[j]):
                    break
                obj = getattr(obj, parts[j])
                if id(obj) in documented:
                    found = ".".join([documented[id(obj)], *parts[j + 1 :]])
            if found and found != name:
                return found
            break
    return None


def _resolve_reference(app, env, node, contnode):
    from sphinx.ext import intersphinx

    if node.get("refdomain") != "py":
        return None
    target = node["reftarget"]
    if target in _external_names:
        new = node.deepcopy()
        new["reftarget"] = _external_names[target]
        if new["reftarget"].startswith("polars:"):
            new["refdomain"] = "std"
            new["reftype"] = "doc"
            new["refexplicit"] = True
        return intersphinx.missing_reference(app, env, new, contnode)
    name = _documented_name(env, target, node.get("py:module"))
    if name is None:
        return None
    return env.get_domain("py").resolve_xref(env, node["refdoc"], app.builder, "obj", name, node, contnode)


def setup(app):
    app.connect("missing-reference", _resolve_reference)
