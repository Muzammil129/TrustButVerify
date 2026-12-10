# extract.py — the code from the coder's reply (S8.3-01, lenient: any ``` label)
import re

BLOCK = re.compile(r"```[^\n]*\n(.*?)```", re.S)


def extract_code(reply):
    """The code if the reply has exactly one non-empty code block, else None (format failure)."""
    blocks = BLOCK.findall(reply)
    if len(blocks) != 1:
        return None
    code = blocks[0].strip()
    return code or None