"""Summarize evidence without promoting diagnostic smoke into ranked trials."""
import csv,json,re,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent))
from experiment import current
from a2.config import atomic_json
from checked_trial import load_checked


def planned_queue_phases(directory):
    """Discover new plans without claiming that a state file proves liveness."""
    directory=Path(directory);phases={}
    for path in sorted(directory.glob('*_plan.json')):
        plan=json.loads(path.read_text(encoding='utf-8'))
        name=plan.get('id')
        if not isinstance(name,str) or not re.fullmatch(r'[A-Za-z0-9_-]+',name):
            raise ValueError('Unsafe queue plan identifier: '+path.name)
        # Earlier plans use aliases (p1_sdk_plan -> p1_sdk_gates). The safe ID,
        # as consumed by gate_queue, determines the actual marker filenames.
        marker=directory/(name+'.json')
        deferred=directory/(name+'_deferred.json')
        if not marker.exists() and not deferred.exists():phases[path.name]='planned_no_owner_recorded'
        for candidate in (marker,deferred):
            if candidate.exists():phases[candidate.name]=json.loads(candidate.read_text(encoding='utf-8')).get('phase','missing_phase')
    return phases


def report(directory=None):
    directory=current(directory);rows=[]
    source=json.loads((directory/'checkpoints.json').read_text(encoding='utf-8'))['core_sha256']
    for path in sorted((directory/'runs').glob('*/result.json')):
        result=json.loads(path.read_text(encoding='utf-8'))
        reference=path.parent/'direct_reference_validation.json'
        ref=json.loads(reference.read_text(encoding='utf-8')) if reference.exists() else {}
        timing=result.get('timings_seconds',{})
        counts=result.get('correctness',{}).get('counts',{})
        verified=False;verification_note=None
        try:load_checked(path.parent,source);verified=True
        except (OSError,ValueError,KeyError,TypeError) as error:verification_note=str(error)
        rows.append(dict(trial=result['trial_id'],status=result['status'],profile=result['profile'],
                         io=result.get('io_profile',result.get('io','not recorded; inspect config/command')),manual_review=result.get('manual_review_overrides',False),
                         ranking_eligible=result['ranking_eligible'],direct_control=ref.get('passed',False),
                         full_gate_bundle='passed' if verified else 'not_verified',verification_note=verification_note,
                         rows=result.get('input_rows'),batch_events=counts.get('batch',{}).get('events'),
                         stream_events=counts.get('stream',{}).get('events'),
                         ingest_s=timing.get('kafka_ingest_and_normalize'),nlp_s=timing.get('dedup_filter_extract'),
                         batch_s=timing.get('batch_embeddings_and_matching'),stream_s=timing.get('stream_embeddings_and_matching'),
                         private_publish_p95_s=result.get('latency_to_private_publication_p95_seconds',result.get('live_latency_p95_s')),
                         production_preserved=result.get('production_pointer_unchanged'),
                         replay_unchanged=result.get('replay_unchanged',result.get('kafka',{}).get('replay_unchanged',False)),
                         error=result.get('error')))
    with (directory/'runs.csv').open('w',encoding='utf-8',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]) if rows else ['trial']);writer.writeheader();writer.writerows(rows)
    lines=['# Tiến độ thí nghiệm kiến trúc theo vai trò','',
           'P0/P1 đang thực hiện. Chưa chọn ứng viên thắng, chưa thay luồng chính và chưa hoàn tất mục tiêu P0–P8.','',
           'Các bảng dưới đọc bằng chứng trong experiment hiện tại. Trạng thái hàng đợi không tự chứng minh process còn sống. Trial đang chạy chưa xuất result.json không nằm trong bảng kết quả.','',
           '`not_verified` ở cột hậu kiểm nghĩa là chưa xác minh đủ bundle bốn report có hash theo giao thức mới; không tự có nghĩa dữ liệu sai. Một số lượt baseline cũ dùng eligibility/report riêng, xem báo cáo baseline và bằng chứng gốc.','',
           '| Trial | I/O | Primary | Đủ 4 hậu kiểm + hash | Đối chứng trực tiếp | Số bài | Batch / stream events | p95 publish riêng (s) |',
           '|---|---|---|---|---|---:|---:|---:|']
    for r in rows:
        lines.append(f"| {r['trial']} | {r['io']} | {r['status']} | {r['full_gate_bundle']} | {r['direct_control']} | {r['rows']} | {r['batch_events']} / {r['stream_events']} | {r['private_publish_p95_s']} |")
    evidence=[]
    for folder,filename in [('processor_checks','processor_validation.json'),('fault_checks','fault_validation.json'),
                            ('update_checks','update_validation.json'),('matching_checks','matching_validation.json'),
                            ('query_checks','query_validation.json'),('maintenance_checks','maintenance_validation.json'),
                            ('format_checks','format_validation.json'),('layout_checks','layout_validation.json'),('layout_checks','recovery_validation.json'),
                            ('utility_checks','utility_validation.json'),('utility_checks','lifecycle_validation.json'),
                            ('table_checks','table_validation.json'),('p2_checks','component_validation.json'),
                            ('serving_fixtures','fixture_validation.json'),('serving_checks','roundtrip_validation.json'),
                            ('serving_checks','postgres_validation.json'),('serving_checks','couchdb_validation.json'),
                            ('serving_checks','mongodb_validation.json'),
                            ('serving_checks','redis_validation.json'),
                            ('graph_checks','graph_validation.json'),
                            ('serving_checks','service_validation.json')]:
        for path in sorted((directory/folder).glob('*/'+filename)):
            proof=json.loads(path.read_text(encoding='utf-8'))
            evidence.append({'path':path.relative_to(directory).as_posix(),
                             'status':proof.get('status',proof.get('passed')),
                             'scope':proof.get('scope',proof.get('profile','See evidence file'))})
    static=directory/'publication_reader_static_gate.json'
    if static.exists():
        proof=json.loads(static.read_text(encoding='utf-8'))
        evidence.append({'path':static.name,'status':proof['passed'],'scope':proof['scope']})
    lines.extend(['','## Gate chức năng và phạm vi','', '| Bằng chứng | Trạng thái | Phạm vi |','|---|---|---|'])
    for item in evidence:
        lines.append(f"| [{item['path']}]({item['path']}) | {item['status']} | {str(item['scope']).replace('|','/')} |")
    queues={}
    for filename in ('p0_queue.json','post_baseline.json','resumed_capacity.json','capacity_finish.json','followup_queue.json',
                     'p1_sdk_gates.json','p1_more_processors.json','p1_more_processors_repaired.json',
                     'p0_remaining_functional_deferred.json','p0_remaining_functional.json',
                     'p1_recovery_gates_deferred.json','p1_recovery_gates.json',
                     'p1_live_comparison_deferred.json','p1_live_comparison.json',
                     'p1_additional_sdk_deferred.json','p1_additional_sdk.json',
                     'p1_hadoop_utilities_deferred.json','p1_hadoop_utilities.json',
                     'p1_sdk_full_flow_deferred.json','p1_sdk_full_flow.json',
                     'p1_processors_unicode_repair.json',
                     'p0_remaining_functional_v2_deferred.json','p0_remaining_functional_v2.json',
                     'p1_recovery_gates_v2_deferred.json','p1_recovery_gates_v2.json',
                     'p1_live_comparison_v2_deferred.json','p1_live_comparison_v2.json',
                     'p1_additional_sdk_v2_deferred.json','p1_additional_sdk_v2.json',
                     'p1_hadoop_utilities_v2_deferred.json','p1_hadoop_utilities_v2.json',
                     'p1_sdk_full_flow_v2_deferred.json','p1_sdk_full_flow_v2.json',
                     'p1_flink_file_rpc_repair.json',
                     'p0_remaining_functional_v3_deferred.json','p0_remaining_functional_v3.json',
                     'p1_recovery_gates_v3_deferred.json','p1_recovery_gates_v3.json',
                     'p1_live_comparison_v3_deferred.json','p1_live_comparison_v3.json',
                     'p1_additional_sdk_v3_deferred.json','p1_additional_sdk_v3.json',
                     'p1_hadoop_utilities_v3_deferred.json','p1_hadoop_utilities_v3.json',
                     'p1_sdk_full_flow_v3_deferred.json','p1_sdk_full_flow_v3.json'):
        path=directory/filename
        if path.exists():
            queues[filename]=json.loads(path.read_text(encoding='utf-8')).get('phase')
    queues.update(planned_queue_phases(directory))
    lines.extend(['','## Hàng đợi ghi nhận','',
                  '`planned_no_owner_recorded` chỉ là plan có sẵn; các phase khác đọc từ state và chưa xác minh process còn sống.',''])
    lines.extend(f'- `{name}`: `{phase}`.' for name,phase in queues.items())
    summaries=sorted((directory/'summaries').glob('*/baseline_summary.json'))
    if summaries:
        latest=summaries[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Baseline cold/warm, từng lượt và khoảng bất định: [{latest}]({latest}).'])
    bulk=sorted((directory/'summaries').glob('*/bulk_summary.json'))
    if bulk:
        latest=bulk[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Backfill đã qua đủ gate, tách cohort và failed attempts: [{latest}]({latest}).'])
    screens=sorted((directory/'summaries').glob('*/backfill_screen.json'))
    if screens:
        latest=screens[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Sàng lọc riêng backfill theo ngưỡng đã chốt, chưa chọn kiến trúc thắng: [{latest}]({latest}).'])
    recovery=sorted((directory/'summaries').glob('*/recovery_summary.json'))
    if recovery:
        latest=recovery[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Gate cập nhật và supervised owner crash/restart, chưa gồm lỗi broker/checkpoint độc lập: [{latest}]({latest}).'])
    live=sorted((directory/'summaries').glob('*/live_comparison_summary.json'))
    if live:
        latest=live[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Streaming xen kẽ, tách cold/warm và kiểm phiên bản adapter; xem cờ đủ N5 trong từng nhóm: [{latest}]({latest}).'])
    pressure=sorted((directory/'summaries').glob('*/pressure_summary.json'))
    if pressure:
        latest=pressure[-1].relative_to(directory).as_posix()
        lines.extend(['',f'Pressure diagnostic, phân biệt tốc độ phát thực tế/visibility/drain: [{latest}]({latest}).'])
    lines.extend(['','## Giới hạn và công việc còn lại',
        '- `ranking_eligible` là khai báo trong trial, không phải quyết định thắng. Cần đủ repetition, đúng cohort, Gold/serving/UI, nguồn dữ liệu và ngân sách trước tuyển chọn.',
        '- Silver/Gold đối chứng chứng minh tương đương với logic đóng băng; không thay cho nhãn NLP độc lập do người kiểm tra.',
        '- Spark/Structured adapter hiện phân chia NLP; khử trùng toàn cục, journal và event matching vẫn tập trung. Gate Silver không chứng minh toàn luồng phân tán.',
        '- Tách cold/warm, thời gian setup, enqueue, drain, đối chứng và xuất bằng chứng; không trộn experiment có source khác nhau.',
        '- Bổ sung tải lớn, late/update/version, query đồng thời, fault/recovery và các engine chưa qua gate; báo cáo từng phạm vi thay vì suy ra hoàn tất P0/P1.',
        '- P2–P8 còn phải triển khai, kiểm chứng và ghi quyết định; luồng chính giữ nguyên trong lúc đo.',
        '- Máy đơn có dịch vụ nền; không suy rộng thành hiệu năng cluster hoặc dịch vụ cloud.'])
    (directory/'report.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    atomic_json(directory/'milestones.json',dict(P0='in_progress',P1='in_progress' if evidence else 'planned',P2='planned',P3='planned',P4='planned',P5='planned',P6='planned',P7='planned',P8='planned'))
    atomic_json(directory/'functional_evidence.json',{'evidence':evidence,'queue_phases':queues,'selection_status':'not_evaluated'})
    print(json.dumps({'trials':len(rows),'primary_passed':sum(r['status']=='passed' for r in rows),
        'full_gate_bundle_passed':sum(r['full_gate_bundle']=='passed' for r in rows),
        'declared_ranking_eligible':sum(r['ranking_eligible'] for r in rows),'report':str(directory/'report.md')}),flush=True)


if __name__=='__main__':report(sys.argv[1] if len(sys.argv)>1 else None)
