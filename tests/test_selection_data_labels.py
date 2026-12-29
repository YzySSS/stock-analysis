import json
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


@unittest.skipUnless(shutil.which('node'),'node required')
class SelectionDataLabelTests(unittest.TestCase):
    def label(self, metrics):
        source=(ROOT/'app/api/web/js/selection.js').read_text()
        helpers=source.split('function selectionFinancialHint',1)[1].split('function normalizeRunResponse',1)[0]
        script='function selectionFinancialHint'+helpers+'\nconsole.log(JSON.stringify([selectionFinancialHint('+json.dumps(metrics)+'), selectionMoneyflowHint('+json.dumps(metrics)+')]))'
        result=subprocess.run(['node','-e',script],capture_output=True,text=True,check=True)
        return json.loads(result.stdout)

    def test_old_empty_fields_never_falsely_claim_complete(self):
        financial,_=self.label({})
        self.assertIn('未记录',financial);self.assertNotIn('字段齐全',financial)

    def test_current_context_explicitly_supplement_not_scoring(self):
        financial,fund=self.label({'financial_data_context':{'role':'supplementary_not_used_in_scoring','status':'available'},
            'moneyflow_data_context':{'usable':True,'collection_time':'2026-12-04 09:33:00'}})
        self.assertIn('未参与',financial);self.assertIn('上游行情时钟未核实',fund)

    def test_old_daily_fund_not_presented_as_today(self):
        _,fund=self.label({'realtime_mf_trade_date':'2026-12-03','realtime_trade_date':'2026-12-04'})
        self.assertIn('不代表当日实时',fund)

    def test_expired_context_shows_daily_fallback(self):
        _,fund=self.label({'moneyflow_data_context':{'usable':False,'fallback':'daily_complete',
                          'daily_moneyflow_available':True,'daily_trade_date':'2026-12-03'}})
        self.assertIn('日频数据（2026-12-03）',fund)

    def test_missing_daily_never_claims_a_valid_fallback(self):
        _,fund=self.label({'moneyflow_data_context':{'usable':False,'fallback':'daily_unavailable',
                          'daily_moneyflow_available':False}})
        self.assertNotIn('使用已完成',fund)
        self.assertIn('不能视作有效资金确认',fund)

    def test_manual_refresh_and_published_preview_never_reuse_previous_results_on_failure(self):
        source = (ROOT / 'app/api/web/js/selection.js').read_text(encoding='utf-8')
        run = source[source.index('async function runSelection('):source.index('async function refreshSelectionPage(')]
        script = run + """
        const fields = {'#strategy-id': {value: 'a_share_sentiment_v05'}, '#selection-run-id': {}};
        const qs = key => fields[key] || {};
        const getMarketBoardValue = () => 'all';
        const noop = () => {};
        const startSelectionRunFeedback = noop, renderSelectionRunningPlaceholder = noop,
              stopSelectionRunFeedback = noop, bindTooltips = noop;
        let lastSelectionResponse, hasExecutedSelection, failed = 0, requests = [];
        const fetchJson = async (url, options) => {
          requests.push(JSON.parse(options.body));
          throw new Error('unavailable');
        };
        function renderSelectionRunError(e) {
          if (e.message !== 'unavailable') throw e;
          failed++;
        }
        (async () => {
          for (const id of ['selection-refresh', 'selection-view-published']) {
            lastSelectionResponse = {items: ['old']};
            fields['#selection-run-id'].value = 'old';
            await runSelection({preventDefault:noop, submitter:{id}});
            if (lastSelectionResponse || fields['#selection-run-id'].value) throw Error('stale result');
          }
          console.log(JSON.stringify([failed, requests.map(r => [r.refresh_snapshot, r.published_only, r.save])]));
        })().catch(err => {console.error(err); process.exitCode = 1;});
        """
        result = subprocess.run(['node', '-e', script], capture_output=True, encoding='utf-8', check=True)
        self.assertEqual(json.loads(result.stdout), [2, [[True, False, False], [False, True, False]]])

    def test_expiry_downgrades_before_get_and_ignores_stale_or_wrong_snapshot(self):
        source = (ROOT / 'app/api/web/js/selection.js').read_text(encoding='utf-8')
        script = source[source.index('function scheduleEvidenceCheck('):source.index('function selectionEvidenceLabel(')]
        script += """
        let lastSelectionResponse, evidenceTimer, refresh, response;
        const setTimeout = fn => {refresh = fn}, clearTimeout = () => {};
        const renderSelectionResults = () => {}, normalizeRunResponse = r => r, qs = () => ({});
        let statuses = [];
        const fetchSelectionRunDetail = async () => {
          statuses.push(lastSelectionResponse.candidate_pools.conditional[0].signal_state);
          return {result:response};
        };
        (async () => {
          for (const [snapshot, time] of [['same', 1], ['different', 2], ['same', 2]]) {
            const freshness = s => ({checked_at:'2026-12-22T11:00:0' + s});
            const row = {signal_state:'research_met', window_status:'within_window', recheck_ms:100};
            lastSelectionResponse = {run_id:'r',input_snapshot_id:'same',data_freshness:freshness(1),
                 checkedLocallyAt:Date.now(),candidate_pools:{conditional:[row]}};
            response = {run_id:'r', input_snapshot_id:snapshot, data_freshness:freshness(time)};
            scheduleEvidenceCheck(lastSelectionResponse);
            await refresh();
            statuses.push(lastSelectionResponse === response);
          }
          console.log(JSON.stringify(statuses));
        })().catch(err => {console.error(err); process.exitCode = 1;});
        """
        result = subprocess.run(['node', '-e', script], capture_output=True, encoding='utf-8', check=True)
        self.assertEqual(json.loads(result.stdout), ["evidence_missing", False, "evidence_missing", False,
                                                    "evidence_missing", True])

    def test_page_asset_version_changed(self):
        page=(ROOT/'app/api/web/pages/selection.html').read_text()
        self.assertIn('20261204data',page)


if __name__=='__main__':unittest.main()
