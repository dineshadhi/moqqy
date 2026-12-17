import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from pr_report import build, cases_from_log, read_archive, render


def case(name, status, reason=""):
    return dict(name=name, status=status, reason=reason)


def run(status="pass", cases=None, reason=""):
    return dict(client="moqqy", relay="other", mode="remote-quic", target="moqt://relay", status=status, reason=reason, cases=cases or [])


def report(*runs, ref="runner123"):
    return dict(schema=1, runner_ref=ref, runs=list(runs))


class ReportTests(unittest.TestCase):
    def test_parse_compose_tap_skips_and_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / 'run.log'
            log.write_text('client-1  | ok 1 - connect\nclient-1  | not ok 2 - fetch\nclient-1  |   message: "timeout waiting for object"\nclient-1  | ok 3 - datagrams # SKIP unsupported transport\nclient-1  | not ok 4 - future # SKIP not implemented\n')
            cases, _ = cases_from_log(log)
            self.assertEqual(cases, [case('connect', 'pass'), case('fetch', 'fail', 'timeout waiting for object'), case('datagrams', 'skip', 'unsupported transport'), case('future', 'skip', 'not implemented')])

    def test_dynamic_measurements_and_repeated_fixture_assertions_use_stable_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / 'run.log'
            log.write_text('ok 1 - ordering (1000 objects)\nnot ok 2 - catalog (fixture A)\n  message: "wrong catalog"\nok 3 - catalog (fixture B)\nok 4 - continuity # SKIP unsupported fixture\nok 5 - continuity (fixture B)\n')
            cases, _ = cases_from_log(log)
            self.assertEqual(cases, [case('ordering', 'pass'), case('catalog', 'fail', 'wrong catalog'), case('continuity', 'skip', 'unsupported fixture')])

    def test_build_run_skips_duplicates_and_missing_logs(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            a = run('skip', reason='')
            a['skip_reason'] = 'relay image unavailable'
            a['mode'] += '-skip'
            b = run('fail')
            b['relay'] = 'missing'
            (directory / 'summary.json').write_text(json.dumps(dict(runs=[a, a, b])))
            result = build([directory], 'pinned')
            self.assertEqual(len(result['runs']), 2)
            self.assertEqual(result['runs'][0]['reason'], 'relay image unavailable')
            self.assertEqual(result['runs'][1]['reason'], 'No TAP log was produced.')

    def test_regressions_existing_failures_and_skips_omit_passes(self):
        before = report(run('fail', [case('was-good', 'pass'), case('was-bad', 'fail'), case('still-good', 'pass')]))
        current = report(run('fail', [case('was-good', 'fail', 'closed'), case('was-bad', 'fail', 'old problem'), case('still-good', 'pass'), case('unsupported', 'skip', 'no fetch support')]))
        text = render(current, before)
        self.assertIn('Regression', text)
        self.assertIn('Existing failure', text)
        self.assertIn('Skipped', text)
        self.assertIn('no fetch support', text)
        self.assertNotIn('still-good', text)
        self.assertLess(text.index('| Regression |'), text.index('| Skipped |'))
        self.assertLess(text.index('| Skipped |'), text.index('| Existing failure |'))

    def test_no_baseline_or_changed_runner_never_claims_regressions(self):
        current = report(run('fail', [case('connect', 'fail', 'timeout')]))
        for before in [None, report(run('pass'), ref='different-runner')]:
            text = render(current, before)
            self.assertNotIn('| Regression |', text)
            self.assertIn('no comparable baseline', text)

    def test_no_tap_failures_and_whole_run_skips_have_reasons(self):
        self.assertIn('| Regression |', render(report(run('fail', reason='container timed out')), report(run())))
        text = render(report(run('skip', reason='missing Docker image')))
        self.assertIn('missing Docker image', text)
        self.assertIn('Skipped', text)

    def test_missing_previously_passing_cases_or_runs_are_reported(self):
        before = report(run('pass', [case('removed', 'pass')]))
        self.assertIn('Not run', render(report(run()), before))
        other = run(); other['relay'] = 'another'
        self.assertIn('Previously passing run absent', render(report(other), before))

    def test_all_success_and_missing_artifacts(self):
        self.assertNotIn('|', render(report(run('pass', [case('connect', 'pass')]))))
        self.assertIn('unavailable', render(None))
        self.assertIn('unavailable', render(report()))

    def test_artifact_text_is_escaped_and_comment_size_is_bounded(self):
        text = render(report(run('skip', reason='@everyone <script> | [click](https://bad)\nnext')))
        self.assertNotIn('@everyone', text)
        self.assertNotIn('<script>', text)
        self.assertNotIn('[click]', text)
        rows = [case(str(n), 'fail', 'x' * 500) for n in range(1000)]
        text = render(report(run('fail', rows)))
        self.assertLess(len(text), 50000)
        self.assertIn('additional non-passing results omitted', text)

    def test_zip_is_read_without_extracting_and_invalid_data_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / 'report.zip'
            good = report(run())
            with zipfile.ZipFile(archive, 'w') as z:
                z.writestr('../should-not-exist', 'payload')
                z.writestr('report.json', json.dumps(good))
            self.assertEqual(read_archive(archive), good)
            self.assertFalse((Path(tmp).parent / 'should-not-exist').exists())
            for bad in [dict(schema=9), dict(good, runs='not a list'), report(run('unexpected'))]:
                with zipfile.ZipFile(archive, 'w') as z:
                    z.writestr('report.json', json.dumps(bad))
                with self.assertRaises(ValueError):
                    read_archive(archive)
            with zipfile.ZipFile(archive, 'w', compression=zipfile.ZIP_DEFLATED) as z:
                z.writestr('report.json', 'x' * (2 * 1024 * 1024 + 1))
            with self.assertRaises(ValueError):
                read_archive(archive)


if __name__ == '__main__':
    unittest.main()
