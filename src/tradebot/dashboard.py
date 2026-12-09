"""Small local web dashboard; data is fetched from the JSON dashboard API."""

PAGE = """<!doctype html>
<html><head><meta charset=utf-8><title>Tradebot Dashboard</title>
<style>
body{font:14px system-ui;margin:2rem;background:#10131a;color:#e8edf7}
select,input,button{margin:.2rem;padding:.4rem}table{width:100%;border-collapse:collapse;margin:1rem 0}
th,td{padding:.45rem;border-bottom:1px solid #29303d;text-align:left}.cards{display:flex;gap:1rem;flex-wrap:wrap}
.card{background:#1a202c;padding:1rem;border-radius:.5rem;min-width:170px}.bad{color:#ff8d8d}.good{color:#78dba9}
</style></head>
<body><h1>Tradebot Dashboard <small id=connection>Connecting...</small></h1>
<p>Live updates are streamed from the tradebot backend. Local ledger estimates; confirm tax figures with broker records and a tax professional.</p>
<div><label>Asset <select id=asset><option value=>All</option><option value=stock>Stocks</option><option value=crypto>Crypto</option></select></label><label>Status <select id=status><option value=>All</option><option>RUNNING</option><option>PAUSED</option><option>STOPPED</option><option>COMPLETED</option><option>FAILED</option><option>CANCELED</option></select></label><label>Search <input id=search placeholder='symbol or exchange'></label><button onclick=load()>Filter</button></div>
<h2>Financial health</h2><div id=health class=cards></div><h2>Jobs</h2><table id=jobs></table><h2>Portfolio (tracked FIFO lots)</h2><table id=holdings></table><h2>Reported exchange balances</h2><table id=balances></table><h2>Recent trades</h2><table id=trades></table>
<script>
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const table=(id,rows,cols)=>document.querySelector(id).innerHTML='<tr>'+cols.map(c=>'<th>'+esc(c)+'</th>').join('')+'</tr>'+rows.map(r=>'<tr>'+cols.map(c=>'<td>'+esc(r[c])+'</td>').join('')+'</tr>').join('');
let socket;
const filters=()=>({asset_class:asset.value,status:status.value,search:search.value});
function jobButton(action,uid,label){return '<button data-action="'+esc(action)+'" data-uid="'+esc(uid)+'">'+label+'</button>'}
function jobTable(rows){jobs.innerHTML='<tr><th>uid</th><th>type</th><th>asset</th><th>state</th><th>exchange</th><th>product</th><th>controls</th></tr>'+rows.map(r=>{let buttons=r.state==='RUNNING'?jobButton('pause',r.uid,'Pause'):r.state==='PAUSED'?jobButton('resume',r.uid,'Resume'):'';if(!['COMPLETED','FAILED','CANCELED'].includes(r.state))buttons+=jobButton('cancel',r.uid,'Cancel');return '<tr><td>'+esc(r.uid)+'</td><td>'+esc(r.type)+'</td><td>'+esc(r.asset_class)+'</td><td>'+esc(r.state)+'</td><td>'+esc(r.exchange)+'</td><td>'+esc(r.product)+'</td><td>'+buttons+'</td></tr>'}).join('')}
function render(d){if(d.error){connection.textContent='Backend unavailable';return}let h=d.financial_health;health.innerHTML=Object.entries(h).filter(([k])=>k!='disclaimer'&&k!='basis_method').map(([k,v])=>'<div class=card><small>'+esc(k.replaceAll('_',' '))+'</small><br><b>'+esc(v)+'</b></div>').join('')+'<p>'+esc(h.disclaimer)+'</p>';jobTable(d.jobs);table('#holdings',d.holdings,['exchange','product','asset_class','quantity','cost_basis','last_price','market_value']);table('#balances',d.reported_balances.map(x=>({exchange:x.exchange,quantities:JSON.stringify(x.quantities??{}),error:x.error??''})),['exchange','quantities','error']);table('#trades',d.trades.slice(-100).reverse(),['at','exchange','product','side','size','price','value','fee','job']);connection.textContent='Live'}
function connect(){if(socket)socket.close();connection.textContent='Connecting...';socket=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws');socket.onopen=()=>socket.send(JSON.stringify({type:'subscribe',filters:filters()}));socket.onmessage=e=>{let m=JSON.parse(e.data);if(m.type==='snapshot')render(m.data);if(m.type==='result')connection.textContent=m.ok?'Live':m.error};socket.onclose=()=>{connection.textContent='Reconnecting...';setTimeout(connect,1000)}}
function load(){if(socket&&socket.readyState===WebSocket.OPEN)socket.send(JSON.stringify({type:'subscribe',filters:filters()}));else connect()}
function control(action,uid){if(action==='cancel'&&!confirm('Cancel this job?'))return;if(!socket||socket.readyState!==WebSocket.OPEN){connection.textContent='Control connection unavailable';return}socket.send(JSON.stringify({type:'job',action,uid}))}
jobs.addEventListener('click',e=>{const button=e.target.closest('button[data-action]');if(button)control(button.dataset.action,button.dataset.uid)});
connect();
</script></body></html>"""
