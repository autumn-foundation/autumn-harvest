//! The inline stylesheet of the dashboard.

pub const STYLE: &str = r#"
*,*::before,*::after{box-sizing:border-box}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;background:#0f172a;color:#e2e8f0}
a{color:#93c5fd;text-decoration:none}
a:hover{text-decoration:underline}
header{background:#1e293b;border-bottom:1px solid #334155;padding:16px 24px;display:flex;align-items:center;justify-content:space-between}
header h1{margin:0;font-size:20px;font-weight:600}
header h1 a{color:#f8fafc;text-decoration:none}
header .subtitle{color:#94a3b8;font-size:13px;margin-left:8px}
header nav{display:flex;gap:16px;font-size:13px}
header nav a{color:#cbd5e1}
header nav a.active{color:#f8fafc;font-weight:600}
main{padding:24px;max-width:1200px;margin:0 auto}
h2{font-size:18px;margin:0 0 16px;color:#f8fafc}
h3{font-size:14px;margin:24px 0 8px;color:#cbd5e1;text-transform:uppercase;letter-spacing:.06em}
.filters{display:flex;gap:12px;align-items:flex-end;margin-bottom:16px;flex-wrap:wrap}
.filters label{display:flex;flex-direction:column;font-size:12px;color:#94a3b8}
.filters select,.filters input{background:#1e293b;color:#e2e8f0;border:1px solid #334155;border-radius:6px;padding:6px 10px;font-size:13px;margin-top:4px}
.filters button{background:#2563eb;color:#fff;border:0;border-radius:6px;padding:8px 14px;font-size:13px;cursor:pointer;align-self:flex-end;height:32px}
.filters button:hover{background:#1d4ed8}
.filters .reset{background:transparent;color:#94a3b8;border:1px solid #334155}
.actions{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.actions form{margin:0}
.actions button{background:#2563eb;color:#fff;border:0;border-radius:6px;padding:6px 10px;font-size:12px;cursor:pointer}
.actions button:hover{background:#1d4ed8}
.actions button.danger{background:#991b1b}
.actions button.danger:hover{background:#7f1d1d}
.bulk-actions{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin:0 0 16px}
.bulk-actions form{margin:0}
.bulk-actions button{background:#2563eb;color:#fff;border:0;border-radius:6px;padding:8px 12px;font-size:13px;cursor:pointer}
.bulk-actions button.danger{background:#991b1b}
.bulk-actions button:disabled{background:#334155;color:#64748b;cursor:not-allowed}
table{width:100%;border-collapse:collapse;background:#1e293b;border-radius:8px;overflow:hidden;font-size:13px}
th,td{padding:10px 14px;text-align:left;border-bottom:1px solid #334155;vertical-align:top}
th{background:#0f172a;color:#94a3b8;font-weight:500;text-transform:uppercase;letter-spacing:.05em;font-size:11px}
tbody tr:last-child td{border-bottom:0}
tbody tr:hover{background:#263449}
tbody tr.stale-row{background:#1c1917}
tbody tr.stale-row:hover{background:#292524}
td code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;color:#cbd5e1}
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:600;letter-spacing:.03em}
.badge.RUNNING{background:#1d4ed8;color:#dbeafe}
.badge.COMPLETED{background:#166534;color:#dcfce7}
.badge.FAILED{background:#991b1b;color:#fee2e2}
.badge.CANCELLED{background:#4b5563;color:#f3f4f6}
.badge.TERMINATED{background:#52525b;color:#f4f4f5}
.badge.UNKNOWN{background:#334155;color:#e2e8f0}
.badge.Active{background:#166534;color:#dcfce7}
.badge.Draining{background:#92400e;color:#fef3c7}
.badge.Stopped{background:#334155;color:#e2e8f0}
.badge.timezone{background:#1e3a8a;color:#93c5fd;border:1px solid #3b82f6}
.timezone-utc{color:#94a3b8;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11px}
.badge-owner{background:#312e81;color:#c7d2fe;border:1px solid #4338ca}
.badge-sev-sev1{background:#7f1d1d;color:#fee2e2;border:1px solid #b91c1c}
.badge-sev-sev2{background:#7c2d12;color:#ffedd5;border:1px solid #c2410c}
.badge-sev-sev3{background:#713f12;color:#fef9c3;border:1px solid #a16207}
.badge-sev-sev4{background:#065f46;color:#d1fae5;border:1px solid #047857}
.banner{padding:12px 16px;border-radius:8px;margin-bottom:20px;font-size:13px;font-weight:500}
.banner.Healthy{background:#14532d;color:#bbf7d0;border:1px solid #166534}
.banner.Degraded{background:#431407;color:#fed7aa;border:1px solid #92400e}
.banner.Unhealthy{background:#450a0a;color:#fecaca;border:1px solid #991b1b}
.flash{background:#172554;color:#bfdbfe;border:1px solid #1d4ed8;padding:10px 14px;border-radius:6px;margin-bottom:16px;font-size:13px}
.shard-header{margin:20px 0 8px;font-size:13px;color:#94a3b8;font-weight:600;text-transform:uppercase;letter-spacing:.06em;border-bottom:1px solid #1e293b;padding-bottom:6px}
.shard-error{background:#1c1917;border:1px solid #57534e;border-radius:6px;padding:12px 16px;color:#a8a29e;font-size:13px;margin-bottom:12px}
.degraded-banner{background:#422006;border:1px solid #a16207;border-radius:6px;padding:12px 16px;color:#fef3c7;font-size:13px;margin-bottom:16px}
.degraded-banner strong{color:#fde68a}
.unhealthy-summary{border-color:#b45309;background:#292524;color:#fed7aa;font-size:13px}
.unhealthy-summary strong{color:#fdba74}
.subtle{color:#94a3b8;font-size:11px;margin-top:2px}
.table-scroll{overflow-x:auto;max-width:100%}
.health-badges{display:flex;flex-direction:column;gap:4px;align-items:flex-start}
tr.schedule-unhealthy td{background:#1c1917}
a.drilldown{font-size:12px;color:#93c5fd;border:1px solid #334155;border-radius:6px;padding:5px 9px}
a.drilldown:hover{background:#1e293b;text-decoration:none}
.kv dt{color:#94a3b8}
.kv dd{margin:0;color:#e2e8f0}
.view-toggle{display:inline-flex;gap:2px;margin:0 0 16px;border:1px solid #334155;border-radius:6px;overflow:hidden;font-size:13px}
.view-toggle a,.view-toggle span{padding:6px 14px;display:inline-block}
.view-toggle a{color:#93c5fd;text-decoration:none}
.view-toggle a:hover{background:#1e293b}
.view-toggle span.active{background:#2563eb;color:#fff;font-weight:600}
.log-filters a{color:#93c5fd;text-decoration:none;padding:2px 8px;border-radius:4px}
.log-filters a:hover{background:#1e293b}
.log-filters a.active{background:#2563eb;color:#fff;font-weight:600}
.summary-stats{display:flex;gap:18px;flex-wrap:wrap;margin:0 0 16px;font-size:13px;color:#94a3b8}
.summary-stats strong{color:#e2e8f0}
.summary-stats .note{color:#fbbf24}
code.sample{display:inline-block;margin:0 4px 2px 0;font-size:11px;color:#cbd5e1}
.pagination{display:flex;gap:8px;align-items:center;margin-top:16px;font-size:13px;color:#94a3b8}
.pagination a,.pagination span{padding:6px 10px;border-radius:6px;border:1px solid #334155}
.pagination a{color:#93c5fd}
.pagination span.disabled{color:#475569}
.card{background:#1e293b;border:1px solid #334155;border-radius:8px;padding:16px;margin-bottom:16px}
.card h3{margin-top:0}
.kv{display:grid;grid-template-columns:180px 1fr;row-gap:6px;column-gap:16px;font-size:13px}
.kv .k{color:#94a3b8}
.kv .v{color:#e2e8f0;word-break:break-all}
pre{background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:6px;padding:12px;overflow:auto;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;margin:0}
.error-banner{background:#7f1d1d;color:#fee2e2;padding:10px 14px;border-radius:6px;margin-bottom:16px;font-size:13px}
.field-error{display:block;background:#7f1d1d;color:#fee2e2;padding:2px 8px;border-radius:4px;font-size:11px;margin-top:4px}
.empty{color:#94a3b8;font-style:italic;padding:24px;text-align:center}
.detail-row{display:flex;gap:16px;align-items:center;margin-bottom:16px;flex-wrap:wrap}
.detail-row .back{color:#93c5fd;font-size:13px}
details{margin-top:8px}
details summary{cursor:pointer;color:#93c5fd;font-size:12px;font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
.detail-block{display:grid;gap:10px;margin-top:10px}
footer{padding:20px 24px;color:#94a3b8;font-size:12px;text-align:center;border-top:1px solid #1e293b;margin-top:32px}
.event-label{font-size:13px}
.event-label code{font-size:11px;color:#94a3b8;margin-left:4px}
.operator-actions{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px}
.operator-actions form{margin:0}
.operator-actions button,.operator-actions a.btn{background:#1e3a5f;color:#93c5fd;border:1px solid #2563eb;border-radius:6px;padding:6px 12px;font-size:12px;cursor:pointer;text-decoration:none;display:inline-block}
.operator-actions button:hover,.operator-actions a.btn:hover{background:#2563eb;color:#fff}
.operator-actions button.danger{background:#450a0a;color:#fca5a5;border-color:#991b1b}
.operator-actions button.danger:hover{background:#991b1b;color:#fff}
.dag-graph-scroll{overflow:auto;max-width:100%;max-height:70vh;border:1px solid #334155;border-radius:8px;background:#0f172a;padding:8px}
.dag-node{stroke:#0f172a;stroke-width:1}
.dag-node.selected{stroke:#f8fafc;stroke-width:2}
.dag-node-label{fill:#f8fafc;font:12px system-ui,-apple-system,sans-serif}
.dag-edge{stroke:#64748b;stroke-width:1.5}
.dag-legend,.timeline-legend{display:flex;flex-wrap:wrap;gap:12px;margin:8px 0;font-size:.8rem;color:#cbd5e1}
.dag-legend span,.timeline-legend span{display:inline-flex;align-items:center;gap:4px}
.dag-legend .swatch,.timeline-legend .swatch{width:12px;height:12px;border-radius:3px;display:inline-block}
.dag-run-current{color:#94a3b8;font-size:11px;margin-left:6px}
.dag-run-detail{color:#94a3b8;font-size:11px;margin-left:8px}
.gantt-scroll{overflow:auto;max-width:100%;max-height:75vh;border:1px solid #334155;border-radius:8px;background:#0f172a;padding:8px}
.gantt-lane-label{fill:#cbd5e1;font:11px system-ui,-apple-system,sans-serif}
.gantt-lane-group{fill:#93c5fd;font:600 11px system-ui,-apple-system,sans-serif}
.gantt-axis-tick{stroke:#334155;stroke-width:1}
.gantt-axis-label{fill:#94a3b8;font:10px system-ui,-apple-system,sans-serif}
.gantt-span{stroke:#0f172a;stroke-width:1}
.gantt-span-open{stroke-dasharray:4 3;stroke:#94a3b8;stroke-width:1.5}
.gantt-span-slowest{stroke:#f8fafc;stroke-width:2}
.gantt-seg-wait{opacity:.55}
.gantt-seg-exec{opacity:1}
.gantt-seg-whole{opacity:1}
.gantt-badge{fill:#f8fafc;font:10px system-ui,-apple-system,sans-serif}
.gantt-pause-band{fill:#78350f;opacity:.28}
.gantt-pause-label{fill:#fbbf24;font:10px system-ui,-apple-system,sans-serif}
.gantt-nd-marker{stroke:#f97316;stroke-width:2;stroke-dasharray:3 2}
.gantt-nd-label{fill:#f97316;font:10px system-ui,-apple-system,sans-serif}
.timeline-rollup{display:flex;flex-wrap:wrap;gap:16px;margin:8px 0;font-size:.85rem;color:#cbd5e1}
.timeline-rollup .stat{display:flex;flex-direction:column;gap:2px}
.timeline-rollup .stat .label{font-size:.7rem;color:#94a3b8;text-transform:uppercase;letter-spacing:.04em}
.timeline-rollup .stat .value{font-size:1rem;color:#e2e8f0}
.live-status{font-size:12px;color:#94a3b8;margin:0 0 8px}
"#;
