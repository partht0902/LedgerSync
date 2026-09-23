// Internal visual QA only. Serves static layout proofs; no application data access.
const http=require('node:http'),fs=require('node:fs'),path=require('node:path');
http.createServer((req,res)=>{const name=path.basename(new URL(req.url,'http://localhost').pathname); const safe=/^(Overview|Exceptions|Timeline|Reports)-(light|dark)\.html$/.test(name)?name:'Overview-light.html';try{res.setHeader('Content-Type','text/html; charset=utf-8');res.end(fs.readFileSync(path.join(__dirname,'docs/ui-preview',safe)));}catch{res.statusCode=404;res.end('Preview not found');}}).listen(4173,'0.0.0.0');
