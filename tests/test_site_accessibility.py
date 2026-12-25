"""Accessibility, WAI-ARIA, responsive layout, and 10-locale checks for Roshi Emissary MCP."""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

from emissary_mcp.dashboard import DASHBOARD_HTML
from emissary_mcp.lan_share import render_lan_signin_gate_html

REPO_ROOT = Path(__file__).resolve().parent.parent
SITE_DIR = REPO_ROOT / "site"
SUPPORTED_LOCALES = ("en", "es", "fr", "de", "ja", "zh", "ko", "pt", "ar", "hi")


def test_site_pages_have_skip_links_landmarks_and_i18n_hooks() -> None:
    pages = ["index.html", "cadence.html", "heartbeats.html", "memory.html", "tools.html", "setup.html"]
    for name in pages:
        text = (SITE_DIR / name).read_text(encoding="utf-8")
        assert 'class="skip-link"' in text, f"{name} missing skip link"
        assert 'href="#main-content"' in text, f"{name} skip link target missing"
        assert '<main id="main-content" class="wrap" tabindex="-1">' in text, f"{name} missing focusable <main>"
        assert '<nav class="nav" aria-label=' in text, f"{name} missing nav aria-label"
        assert '<footer role="contentinfo">' in text, f"{name} missing footer role"
        assert 'href="style.css"' in text, f"{name} missing style.css link"
        assert 'src="app.js"' in text, f"{name} missing app.js link"
        assert 'id="roshiLangSelect"' in text, f"{name} missing language selector"
        for loc in SUPPORTED_LOCALES:
            assert f'value="{loc}"' in text, f"{name} missing locale option {loc}"

    tools_html = (SITE_DIR / "tools.html").read_text(encoding="utf-8")
    assert 'class="table-wrap"' in tools_html
    assert '<th scope="col"' in tools_html


def test_site_css_has_skip_link_focus_overflow_and_mobile_rules() -> None:
    css = (SITE_DIR / "style.css").read_text(encoding="utf-8")
    assert ".skip-link" in css
    assert ":focus-visible" in css
    assert ".sr-only" in css
    assert "overflow-x: clip" in css
    assert ".table-wrap" in css
    assert "@media (max-width: 720px)" in css
    assert "prefers-reduced-motion: reduce" in css
    assert "forced-colors: active" in css


def test_site_app_js_uses_no_innerhtml_and_supports_10_locales() -> None:
    app_js = (SITE_DIR / "app.js").read_text(encoding="utf-8")
    for forbidden in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert forbidden not in app_js, f"Forbidden DOM sink {forbidden} in site/app.js"
    assert "Intl.Locale" in app_js
    assert "navigator.languages" in app_js
    assert '"rtl"' in app_js
    for loc in SUPPORTED_LOCALES:
        assert f'"{loc}"' in app_js or f"{loc}:" in app_js


def test_dashboard_and_pairing_templates_have_landmarks_locale_init_and_valid_scripts(tmp_path: Path) -> None:
    assert 'class="skip-link"' in DASHBOARD_HTML
    assert '<main id="main-content" class="main-pane" tabindex="-1">' in DASHBOARD_HTML
    assert 'role="tablist"' in DASHBOARD_HTML
    assert len(re.findall(r'<button[^>]*\brole="tab"', DASHBOARD_HTML)) == 7
    assert 'role="tabpanel"' in DASHBOARD_HTML
    assert 'id="dashLangSelect"' in DASHBOARD_HTML
    assert "overflow-x: clip" in DASHBOARD_HTML
    assert "prefers-reduced-motion: reduce" in DASHBOARD_HTML

    gate_html = render_lan_signin_gate_html("Roshi's Emissary MCP", canonical_hostname="roshi.emissary.local").decode("utf-8")
    assert 'class="skip-link"' in gate_html
    assert '<main id="main-content" tabindex="-1">' in gate_html
    assert 'for="tok-input"' in gate_html
    assert 'role="alert"' in gate_html
    assert 'id="lanLangSelect"' in gate_html
    for loc in SUPPORTED_LOCALES:
        assert f'value="{loc}"' in DASHBOARD_HTML
        assert f'value="{loc}"' in gate_html

    node_bin = shutil.which("node")
    if node_bin:
        scripts = re.findall(r"<script(?:\s[^>]*)?>([\s\S]*?)</script>", DASHBOARD_HTML)
        scripts += re.findall(r"<script(?:\s[^>]*)?>([\s\S]*?)</script>", gate_html)
        assert len(scripts) >= 3
        for idx, body in enumerate(scripts):
            js_file = tmp_path / f"inline_{idx}.js"
            js_file.write_text(body, encoding="utf-8")
            proc = subprocess.run([node_bin, "--check", str(js_file)], capture_output=True, text=True)
            assert proc.returncode == 0, f"Inline script {idx} syntax error: {proc.stderr}"
