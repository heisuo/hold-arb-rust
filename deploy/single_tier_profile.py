"""Public configuration transform; preserves mode, credentials and collector settings."""
import re


def configure(text):
    assert re.search(r'^mode\s*=\s*"shadow"', text, re.M), 'only SHADOW deployment supported'
    tiers = list(re.finditer(r'^\[\[strategy\.tiers\]\].*?(?=^\[|\Z)', text, re.M | re.S))
    assert len(tiers) == 10
    # Refuse nested directional overrides instead of silently retaining an old policy.
    assert '[strategy.tiers.' not in text
    for match in reversed(tiers):
        block = match.group()
        entry = re.search(r'^entry_sum\s*=\s*"([0-9.]+)"', block, re.M).group(1)
        active = entry == '0.80'
        replacement = ('[[strategy.tiers]]\n'
                       f'enabled = {str(active).lower()}\n'
                       f'entry_sum = "{entry}"\n'
                       f'exit_policy = "{"take_profit" if active else "settlement"}"\n')
        if active:
            replacement += 'tp_bid_sum = "0.97"\n'
        text = text[:match.start()] + replacement + text[match.end():]
    text = re.sub(r'^(strict_entry_threshold|single_shot_exit)\s*=.*\n', '', text, flags=re.M)
    text, n = re.subn(r'(\[strategy\]\s*\nversion\s*=\s*)\d+', r'\g<1>3\nstrict_entry_threshold = true\nsingle_shot_exit = true', text)
    assert n == 1
    section = re.search(r'^\[notifications\].*?(?=^\[|\Z)', text, re.M | re.S)
    assert section
    block = re.sub(r'^channel\s*=.*\n', '', section.group(), flags=re.M)
    block = block.replace('[notifications]\n', '[notifications]\nchannel = "app"\n')
    text = text[:section.start()] + block + text[section.end():]
    return text


if __name__ == '__main__':
    import pathlib
    import sys
    p = pathlib.Path(sys.argv[1])
    p.write_text(configure(p.read_text(encoding='utf-8')), encoding='utf-8')
