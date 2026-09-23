// Browser QA adapter: actual frontend, synthetic API only. Not used by local launcher.
const http=require('node:http'),fs=require('node:fs'),path=require('node:path');
const root=__dirname,fixture=JSON.parse(fs.readFileSync(path.join(root,'src/ui/assets/preview.json'),'utf8'));
const snapshot=()=>({...fixture,preview:true,csrf_token:'preview-read-only'});
http.createServer((req,res)=>{const u=new URL(req.url,'http://localhost');let result,status=200,type='application/json';
if(u.pathname==='/api/snapshot')result=snapshot();
else if(u.pathname==='/api/operation'){const k=u.searchParams.get('key');result={revisions:(fixture.reconciliation_revision||[]).filter(r=>r.operation_key===k),events:(fixture.canonical_event||[]).filter(r=>r.operation_key===k),audit:[]};}
else if(u.pathname==='/api/report')result=(fixture.report_result||[]).filter(r=>r.run_id===u.searchParams.get('id'));
else if(u.pathname==='/api/acknowledge'){status=400;result={error:'Preview data is read-only.'};}
else if(u.pathname==='/api/report.csv'){type='text/csv';result='txn_ref,match_status\n'+(fixture.report_result||[]).filter(r=>r.run_id===u.searchParams.get('id')).map(r=>r.txn_ref+','+r.match_status).join('\n');}
else{const assets={'/':['index.html','text/html'],'/app.js':['app.js','text/javascript'],'/style.css':['style.css','text/css'],'/eclipse.css':['eclipse.css','text/css'],'/assets/reconciliation-sculpture.png':['assets/reconciliation-sculpture.png','image/png']};const item=assets[u.pathname];if(item){type=item[1];result=fs.readFileSync(path.join(root,'web',item[0]));}else{status=404;result={error:'Not found'};}}
res.writeHead(status,{'Content-Type':type,'Cache-Control':'no-store'});res.end(Buffer.isBuffer(result)||typeof result==='string'?result:JSON.stringify(result));}).listen(Number(process.env.PORT)||4173,'0.0.0.0');

