"""
Tests for the declarative config validation introduced by t_6081478a.

The bug these exist for: config.yaml was parsed with chains of
``if '<key>' in block`` tests, so a key the loader did not know was not an
error — it was a silently dropped line, and the dataclass default won for the
life of the process. The shipped grocery/config.yaml had four such keys, one of
them (``scenarios.promotion.discount_pct``) sitting in a file with a comment
implying it was live.

Each test below pins one behaviour:
  * a typo'd key raises, and names the key
  * a wrong type raises, and says what it wanted
  * every problem is reported at once, not one per restart
  * a rejected document applies nothing (no half-applied config)
  * the shipped config.yaml validates clean
  * the schema and the dataclasses cannot drift apart
"""
import dataclasses
import hashlib
import os
import sys

import pytest
import yaml

from grocery.generator import config as gc

# The exception must be imported under the SAME module name config.py used.
# This repo loads generator modules twice — once flat (`from config_schema
# import ...`, which works because grocery/generator is on sys.path) and once as
# `grocery.generator.config_schema` (a PEP 420 namespace package). Same file,
# two module objects, two distinct class objects, so pytest.raises against the
# wrong one never matches. Existing modules/models/*.py already carry this
# shape; the tests just have to import the way the code under test does.
from config_schema import ConfigValidationError, validate_and_apply


def _write(tmp_path, text):
    p = tmp_path / 'config.yaml'
    p.write_text(text)
    return str(p)


def _load(tmp_path, text, monkeypatch=None):
    """load_config() with CONF_PATH pointed at a temp file."""
    import os
    path = _write(tmp_path, text)
    old = os.environ.get('CONF_PATH')
    os.environ['CONF_PATH'] = path
    try:
        return gc.load_config()
    finally:
        if old is None:
            os.environ.pop('CONF_PATH', None)
        else:
            os.environ['CONF_PATH'] = old


# ---------------------------------------------------------------------------
# the defect
# ---------------------------------------------------------------------------

def test_typo_in_key_raises(tmp_path):
    """The whole point: `tick_interval_secondz` used to be silently ignored.

    Pre-t_6081478a this loaded cleanly and left tick_interval_seconds at its
    default of 30 while the operator believed it was 999 — a generator running
    at a third of the intended cadence with no error anywhere.
    """
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'generator:\n  tick_interval_secondz: 999\n')

    assert 'generator.tick_interval_secondz' in str(exc.value)


def test_unknown_top_level_block_raises(tmp_path):
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'volume:\n  store_count: 9\n')

    assert 'volume' in str(exc.value)


def test_unknown_key_inside_known_block_raises(tmp_path):
    """The block is known but the key is not — the subtle case, and the one
    that bit the shipped file."""
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'pricing:\n  tax_rt: 0.09\n')

    assert 'pricing.tax_rt' in str(exc.value)


def test_error_suggests_the_real_key(tmp_path):
    """A typo has to be actionable without opening the source."""
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'pricing:\n  tax_rat: 0.09\n')

    assert 'tax_rate' in str(exc.value)


def test_bad_subkey_in_a_min_max_block_raises(tmp_path):
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'volumes:\n  pos_transactions_per_day:\n    minimum: 5\n')

    assert 'minimum' in str(exc.value)


def test_min_greater_than_max_raises(tmp_path):
    """An inverted range otherwise draws from an empty interval, which shows up
    as a quietly wrong row count rather than an error."""
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'volumes:\n  pos_transactions_per_day:\n    min: 900\n    max: 100\n')

    assert 'min (900)' in str(exc.value)
    assert 'max (100)' in str(exc.value)


# ---------------------------------------------------------------------------
# types
# ---------------------------------------------------------------------------

def test_wrong_type_raises_with_expected_type(tmp_path):
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'pricing:\n  tax_rate: "seven percent"\n')

    msg = str(exc.value)
    assert 'pricing.tax_rate' in msg
    assert 'number' in msg


def test_int_field_rejects_a_boolean(tmp_path):
    """`store_count: true` is a bool in YAML, and bool is a subclass of int —
    a naive int() would read it as 1."""
    with pytest.raises(ConfigValidationError):
        _load(tmp_path, 'locations:\n  store_count: true\n')


def test_list_field_rejects_a_scalar(tmp_path):
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'volumes:\n  hourly_weights: 0.5\n')

    assert 'list' in str(exc.value)


def test_int_field_accepts_a_whole_float(tmp_path):
    """YAML has no int type, so `30.0` for an int key is legitimate."""
    cfg = _load(tmp_path, 'generator:\n  tick_interval_seconds: 30.0\n')
    assert cfg.generator.tick_interval_seconds == 30


# ---------------------------------------------------------------------------
# collected errors, and all-or-nothing application
# ---------------------------------------------------------------------------

def test_every_problem_is_reported_at_once(tmp_path):
    """Three typos must cost one edit cycle, not three restarts."""
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, (
            'generator:\n'
            '  tick_interval_secondz: 1\n'
            'pricing:\n'
            '  tax_rt: 0.09\n'
            'loyalty:\n'
            '  signup_rt: 0.1\n'
        ))

    msg = str(exc.value)
    assert '3 problems' in msg
    for key in ('generator.tick_interval_secondz', 'pricing.tax_rt',
                'loyalty.signup_rt'):
        assert key in msg


def test_rejected_document_applies_nothing(tmp_path):
    """A half-applied config is worse than a rejected one: the operator fixes
    one key, restarts, and gets a different silent failure from the next."""
    good = {'pricing': {'tax_rate': 0.5}}
    bad = {'pricing': {'tax_rate': 0.5, 'tax_rt': 0.09}}

    cfg_ok = gc.Config()
    gc._apply_yaml(cfg_ok, good)
    assert cfg_ok.pricing.tax_rate == 0.5

    cfg_bad = gc.Config()
    with pytest.raises(ConfigValidationError):
        gc._apply_yaml(cfg_bad, bad)

    # The valid key in the rejected document must NOT have landed.
    assert cfg_bad.pricing.tax_rate != 0.5


# ---------------------------------------------------------------------------
# known-unused keys
# ---------------------------------------------------------------------------

def test_known_unused_key_warns_but_does_not_fail(tmp_path):
    """A shipped-but-inert key must not brick an existing install — but it must
    not look effective either, so it comes back as a warning rather than an
    error."""
    cfg = gc.Config()
    warnings = validate_and_apply(
        cfg,
        {'scenarios': {'holiday_week': {'coupon_use_boost': 1.5}}},
        gc.SCHEMA, unused=gc.KNOWN_UNUSED)

    assert len(warnings) == 1
    assert 'holiday_week.coupon_use_boost' in warnings[0]


def test_known_unused_key_still_applies_its_valid_siblings(tmp_path):
    """A warning is not a rejection: the rest of the block must still land."""
    cfg = gc.Config()
    validate_and_apply(
        cfg,
        {'scenarios': {'holiday_week': {'coupon_use_boost': 1.5,
                                        'volume_multiplier': 2.5}}},
        gc.SCHEMA, unused=gc.KNOWN_UNUSED)

    assert cfg.scenarios.holiday_week_multiplier == 2.5


# ---------------------------------------------------------------------------
# aliases — a renamed knob must not wedge a config volume (t_59aff4a9)
# ---------------------------------------------------------------------------

# The exact document shape a pre-t_6bd8199e image wrote into test/107's /config
# volume: the OLD key name, still on disk long after the branch that renamed it
# merged. Rolling a merged image onto that slot raised ConfigValidationError and
# crash-looped the generator while the container read healthy (t_59aff4a9). The
# rename is real now, so the old spelling is the deprecated alias and the new one
# is canonical — both directions have to boot on one number.
LEGACY_VOLUME_YAML = """\
generator:
  tick_interval_seconds: 30
  simulation_minutes_per_tick: 15
  backfill_lookback_days: 30
locations:
  store_count: 3
  warehouse_count: 1
"""

# The same volume as a branch image wrote it, and as this tree now ships it.
CANONICAL_VOLUME_YAML = LEGACY_VOLUME_YAML.replace('backfill_lookback_days',
                                                   'backfill_window_days')


def test_a_legacy_volume_copy_boots(tmp_path):
    """A volume written before the rename must load on the merged tree."""
    cfg = _load(tmp_path, LEGACY_VOLUME_YAML)

    assert cfg.generator.backfill_window_days == 30
    assert cfg.generator.backfill_lookback_days == 30   # old attribute still reads
    assert cfg.locations.store_count == 3


def test_the_canonical_spelling_is_not_a_deprecation(tmp_path):
    """The shipped spelling is the one nobody should have to apologise for."""
    cfg = gc.Config()
    warnings = validate_and_apply(
        cfg, {'generator': {'backfill_window_days': 30}}, gc.SCHEMA,
        unused=gc.KNOWN_UNUSED, aliases=gc.ALIASES)

    assert warnings == []
    assert cfg.generator.backfill_window_days == 30


def test_alias_applies_its_value_to_the_canonical_field(tmp_path):
    """Not just 'accepted' — the number has to land on the knob the generator
    reads, or the alias is the silent no-op this module exists to prevent."""
    cfg = _load(tmp_path, 'generator:\n  backfill_lookback_days: 7\n')

    assert cfg.generator.backfill_window_days == 7
    assert cfg.generator.backfill_lookback_days == 7


def test_alias_reports_itself_as_deprecated(tmp_path):
    """A stale volume has to be visible, not merely tolerated: the warning names
    the canonical key the operator should write."""
    cfg = gc.Config()
    warnings = validate_and_apply(
        cfg, {'generator': {'backfill_lookback_days': 30}}, gc.SCHEMA,
        unused=gc.KNOWN_UNUSED, aliases=gc.ALIASES)

    assert len(warnings) == 1
    assert 'generator.backfill_lookback_days' in warnings[0]
    assert 'generator.backfill_window_days' in warnings[0]
    assert 'deprecated' in warnings[0]


def test_canonical_key_wins_over_the_alias_in_either_order():
    """Both spellings in one file is one number: the canonical key decides, and
    the alias is reported IGNORED rather than silently overwriting it."""
    for text in ({'backfill_lookback_days': 5, 'backfill_window_days': 9},
                 {'backfill_window_days': 9, 'backfill_lookback_days': 5}):
        cfg = gc.Config()
        warnings = validate_and_apply(
            cfg, {'generator': text}, gc.SCHEMA,
            unused=gc.KNOWN_UNUSED, aliases=gc.ALIASES)

        assert cfg.generator.backfill_window_days == 9, text
        assert any('ignored' in w for w in warnings), warnings


def test_alias_is_type_checked_like_its_canonical_rule(tmp_path):
    """An alias is not a free pass: the canonical rule's coercion still applies,
    and the message names the key the operator actually wrote."""
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'generator:\n  backfill_lookback_days: thirty\n')

    assert 'generator.backfill_lookback_days' in str(exc.value)
    assert 'integer' in str(exc.value)


def test_alias_to_a_missing_rule_is_refused():
    """A product table that points an alias at nothing would silently drop the
    operator's key — refuse it at validation rather than at the next restart."""
    with pytest.raises(ValueError) as exc:
        validate_and_apply(gc.Config(), {'generator': {'backfill_window_days': 1}},
                           gc.SCHEMA,
                           aliases={('generator', 'backfill_window_days'):
                                    (('generator', 'nope'), 'because')})

    assert 'nope' in str(exc.value)


def test_alias_to_a_fanout_rule_is_refused():
    """'Which of these two containers wins' has no obvious answer, so the table
    may not express it."""
    with pytest.raises(ValueError) as exc:
        validate_and_apply(
            gc.Config(), {}, gc.SCHEMA,
            aliases={('generator', 'backfill_window_days'): (
                ('locations', 'store_employees_per_location'), 'because')})

    assert 'fan-out' in str(exc.value)


def test_every_shipped_alias_targets_a_schema_rule():
    """The table is data, so it can rot: this fails the moment an alias outlives
    the rule it stands in for."""
    from config_schema import _normalize

    rules = _normalize(gc.SCHEMA)
    for alias_path, (canonical_path, reason) in gc.ALIASES.items():
        assert canonical_path in rules, (alias_path, canonical_path)
        assert rules[canonical_path][1] is None, (alias_path, 'fan-out target')
        assert reason, f'{alias_path} carries no reason'


# ---------------------------------------------------------------------------
# the boot gate (t_59aff4a9) — check_config_file is what entrypoint.sh runs
# ---------------------------------------------------------------------------

def test_check_config_file_accepts_the_shipped_config():
    _gen_dir, product_dir = _generator_dir()
    ok, report = gc.check_config_file(os.path.join(product_dir, 'config.yaml'))

    assert ok, report
    assert 'keys accepted' in report
    # The effective values are the point of a gate: they are the answer to
    # "which config did this container just start on?"
    assert 'backfill_window_days=30' in report


def test_check_config_file_rejects_what_load_config_rejects(tmp_path):
    """The gate and the generator must not be able to disagree."""
    path = _write(tmp_path, 'generator:\n  tick_interval_secondz: 999\n')

    ok, report = gc.check_config_file(path)

    assert ok is False
    with pytest.raises(ConfigValidationError) as exc:
        _load(tmp_path, 'generator:\n  tick_interval_secondz: 999\n')
    assert 'generator.tick_interval_secondz' in report
    assert 'unknown key' in report
    assert report.strip() == str(exc.value).strip()


def test_check_config_file_boots_a_legacy_volume_and_says_why(tmp_path):
    """The whole card in one assertion: a volume written before the rename is
    accepted, and the gate's report tells the operator the key is deprecated."""
    path = _write(tmp_path, LEGACY_VOLUME_YAML)

    ok, report = gc.check_config_file(path)

    assert ok, report
    assert 'backfill_window_days' in report
    assert 'deprecated' in report
    assert 'backfill_window_days=30' in report


def test_check_config_file_defaults_to_the_volume_copy(tmp_path, monkeypatch):
    """The gate must inspect /config/config.yaml (the file that RUNS), not
    /app/config.yaml — misreading the image copy is the bug that hid this."""
    path = _write(tmp_path, CANONICAL_VOLUME_YAML)
    monkeypatch.setenv('CONF_PATH', path)

    ok, report = gc.check_config_file()

    assert ok, report
    assert path in report


def test_a_deprecated_key_is_logged_once_not_every_tick(tmp_path, caplog):
    """config.yaml is re-read every tick (~2880/day). A warning about a static
    property of the document must not bury itself: once per process in the log,
    but still returned on every call so the boot gate can report the file it is
    looking at right now."""
    path = _write(tmp_path, LEGACY_VOLUME_YAML)
    cfg = gc.Config(conf_path=path)
    import logging
    gc._logged_warnings.clear()      # the dedupe is per PROCESS
    with caplog.at_level(logging.WARNING, logger=gc.__name__):
        gc._apply_yaml(cfg, gc._load_yaml(path), [])
        gc._apply_yaml(cfg, gc._load_yaml(path), [])
        warnings = gc._apply_yaml(cfg, gc._load_yaml(path), [])

    deprecated = [r for r in caplog.records if 'deprecated' in r.getMessage()]
    assert len(deprecated) == 1, [r.getMessage() for r in caplog.records]
    assert len(warnings) == 1 and 'deprecated' in warnings[0]


def _cli_env(path):
    """Env for the `main.py --check-config` child: CONF_PATH at the document
    under test, and the parent's import path, so the child resolves `yaml` and
    `config_schema` exactly the way this process did (a venv in the image, a
    scratch dependency target on the bench host)."""
    env = dict(os.environ, CONF_PATH=path)
    env['PYTHONPATH'] = os.pathsep.join(p for p in sys.path if p)
    return env


def test_check_config_cli_exits_zero_on_a_good_file(tmp_path):
    """The command the entrypoint actually calls, end to end."""
    import subprocess
    gen_dir, product_dir = _generator_dir()
    path = _write(tmp_path, LEGACY_VOLUME_YAML)

    proc = subprocess.run([sys.executable, os.path.join(gen_dir, 'main.py'),
                           '--check-config'], cwd=gen_dir, env=_cli_env(path),
                          capture_output=True, text=True, timeout=120)

    assert proc.returncode == 0, proc.stderr
    assert 'deprecated' in proc.stdout
    assert 'keys accepted' in proc.stdout


def test_check_config_cli_exits_non_zero_on_a_rejected_file(tmp_path):
    """Non-zero is what makes the gate fail the boot instead of supervisord
    turning it into a FATAL line nobody reads."""
    import subprocess
    gen_dir, _product_dir = _generator_dir()
    path = _write(tmp_path, 'generator:\n  backfill_window_dayz: 30\n')

    proc = subprocess.run([sys.executable, os.path.join(gen_dir, 'main.py'),
                           '--check-config'], cwd=gen_dir, env=_cli_env(path),
                          capture_output=True, text=True, timeout=120)

    assert proc.returncode != 0, proc.stdout
    assert 'unknown key' in proc.stderr
    assert 'backfill_window_dayz' in proc.stderr


# ---------------------------------------------------------------------------
# the shipped files
# ---------------------------------------------------------------------------

def _generator_dir():
    """The directory holding config.py — however this run imported it.

    `gc.__file__` is not reliable here: pytest puts grocery/generator on
    sys.path (only tests/ has an __init__.py), so config may be loaded as the
    flat module `config` OR as `grocery.generator.config`. Both name the same
    file, so resolve the directory from __file__ and search upward for the
    shipped config.yaml rather than assuming a depth.
    """
    here = os.path.dirname(os.path.abspath(gc.__file__))
    for up in range(4):
        candidate = os.path.abspath(os.path.join(here, *(['..'] * up)))
        if os.path.exists(os.path.join(candidate, 'config.yaml')):
            return here, candidate
    return here, os.path.abspath(os.path.join(here, '..'))


def _shipped_yaml():
    """The repo's own grocery/config.yaml — the file the compose stack mounts
    read-only into the generator, and the one an operator edits."""
    _gen_dir, product_dir = _generator_dir()
    path = os.path.join(product_dir, 'config.yaml')
    if not os.path.exists(path):
        pytest.skip(f'{path} not found')
    with open(path) as f:
        return yaml.safe_load(f)


def test_shipped_config_yaml_validates():
    """The repo's own config.yaml must pass. If this fails, the file and the
    loader disagree and that is a bug in one of them."""
    data = _shipped_yaml()

    cfg = gc.Config()
    gc._apply_yaml(cfg, data)
    assert cfg.generator.tick_interval_seconds == 30


def test_shipped_config_yaml_hourly_weights_sum_to_one():
    """The scenario engine scales volume by weight x 24, so a sum of anything
    but 1.0 rescales a whole day of volume."""
    weights = _shipped_yaml()['volumes']['hourly_weights']
    assert len(weights) == 24
    assert abs(sum(weights) - 1.0) < 1e-6


def test_shipped_standalone_config_yaml_also_validates():
    """The standalone image bakes in its own config.yaml, which is a strict
    subset of the mounted one. If it drifts out of the schema the all-in-one
    image would fail to boot with no compose stack to debug against."""
    _gen_dir, product_dir = _generator_dir()
    path = os.path.join(product_dir, 'standalone', 'config.yaml')
    if not os.path.exists(path):
        pytest.skip('standalone config not found')
    with open(path) as f:
        data = yaml.safe_load(f)

    cfg = gc.Config()
    gc._apply_yaml(cfg, data)


# ---------------------------------------------------------------------------
# schema / dataclass agreement
# ---------------------------------------------------------------------------

def test_every_schema_attr_path_names_a_real_field():
    """The schema's whole value is that it is complete. A rule pointing at a
    field that does not exist raises at validation time — but only once that
    particular key is in someone's config file, which is the worst possible
    moment to find out the schema was wrong."""
    cfg = gc.Config()
    from config_schema import _normalize

    for _yaml_path, (attr_path, subs, _v) in _normalize(gc.SCHEMA).items():
        if subs is not None:
            for leaf in subs.values():
                _resolve(cfg, attr_path + (leaf,))
        else:
            _resolve(cfg, attr_path)


def _resolve(cfg, attr_path):
    obj = cfg
    for name in attr_path[:-1]:
        obj = getattr(obj, name)
    names = {f.name for f in dataclasses.fields(obj)}
    assert attr_path[-1] in names, (
        f'schema points at {attr_path} but the dataclass has {sorted(names)}')


def test_every_dataclass_config_field_is_in_the_schema():
    """The converse of the test above, and the one that keeps a new knob from
    being added to Config and quietly never read from the YAML."""
    from config_schema import _normalize

    cfg = gc.Config()
    mapped = set()
    for _y, (attr_path, subs, _v) in _normalize(gc.SCHEMA).items():
        if subs is not None:
            mapped.update(attr_path + (leaf,) for leaf in subs.values())
        else:
            mapped.add(attr_path)

    # Fields set from the environment, not from YAML.
    env_only = {'db_host', 'db_port', 'db_user', 'db_password', 'db_name', 'conf_path'}

    missing = []
    for f in dataclasses.fields(cfg):
        if dataclasses.is_dataclass(getattr(cfg, f.name)) or f.name in env_only:
            continue
        if (f.name,) not in mapped:
            missing.append(f.name)

    assert not missing, (
        f'Config fields nothing reads from config.yaml: {missing}. Either add '
        f'them to SCHEMA (if an operator should be able to set them) or '
        f'delete the field.')


def test_config_schema_copies_are_identical():
    """Each generator image is built with `context: ./generator`, so this module
    is copied into each product. The copies must not drift.

    The repo root is found by walking up for base/config_schema.py rather than
    assuming a fixed depth — a depth assumption is exactly the kind of thing
    that makes this test skip in a container and pass in CI.
    """
    gen_dir, _product_dir = _generator_dir()

    repo_root = None
    probe = os.path.abspath(gen_dir)
    for _ in range(6):
        if os.path.exists(os.path.join(probe, 'base', 'config_schema.py')):
            repo_root = probe
            break
        parent = os.path.dirname(probe)
        if parent == probe:
            break
        probe = parent

    if repo_root is None:
        pytest.skip('base/config_schema.py not found above the generator dir')

    def digest(p):
        with open(p, 'rb') as f:
            return hashlib.sha256(f.read()).hexdigest()

    canonical = os.path.join(repo_root, 'base', 'config_schema.py')
    copies = [
        os.path.join(repo_root, product, 'generator', 'config_schema.py')
        for product in ('grocery', 'gas-station', 'support')
    ]
    copies = [c for c in copies if os.path.exists(c)]

    want = digest(canonical)
    drifted = [c for c in copies if digest(c) != want]
    assert not drifted, (
        f'these config_schema.py copies have drifted from base/config_schema.py: '
        f'{drifted}')
