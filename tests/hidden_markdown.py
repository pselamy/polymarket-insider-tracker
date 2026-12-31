"""Ways to keep text or a picture in a Markdown file without GitHub showing it.

Each template was rendered once by GitHub's own Markdown service (`POST /markdown`, mode `gfm`).
`{}` stands for the hidden Markdown.
"""

from __future__ import annotations

HIDDEN_ON_GITHUB: dict[str, str] = {
    "comment": "<!-- {} -->",
    "collapsed block": "<details>\n<summary>More</summary>\n\n{}\n\n</details>",
    "collapsed block inside a line": "More: <details><summary>here</summary>{}</details>",
    "link reference definition": '[//]: # "{}"',
    "link title": '[More](# "{}")',
    "alternative text": "![{}](docs/images/trade-to-alert.svg#text)",
    "footnote at the end of the page": "More[^1]\n\n[^1]: {}",
    "footnote nothing refers to": "[^1]: {}",
    "code fence label": "```text {}\n```",
    "processing instruction": "<?x {} ?>",
    "character data section": "<![CDATA[{}]]>",
    "declaration": "<!X {}>",
    "video fallback": "<video>{}</video>",
}


def hide(markdown: str, way: str) -> str:
    """Return the Markdown as it looks after someone hid it that way."""
    return HIDDEN_ON_GITHUB[way].format(markdown)
