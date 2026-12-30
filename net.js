/* Onlayn otaq: açıq MQTT serverləri üzərindən. Linkdəki #oda-kod eyni olanlar bir-birini görür. */
(()=>{
const AB='abcdefghjkmnpqrstuvwxyz23456789',rn=n=>[...crypto.getRandomValues(new Uint8Array(n))].map(v=>AB[v%AB.length]).join('');
let code=(location.hash.match(/^#oda-([a-z0-9]{4,20})$/)||[])[1];if(!code){code=rn(10);history.replaceState(null,'','#oda-'+code)}
addEventListener('hashchange',()=>location.reload());
window.ODA=code;
const SV=window.BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://mqtt.eclipseprojects.io:443/mqtt'],id=rn(12),T0='bakisurusu/v3/'+code+'/',P=new Map(),onP=[],onC=[],cl=[];
let me={peer:id,isMe:true,sameTab:true,kind:'viewer',presence:{}},n=Date.now(),dirty=true,last=0,up=null,q=false;
const fire=()=>{if(q)return;q=true;setTimeout(()=>{q=false;const peers=[me,...[...P.values()].map(p=>p.e)];onP.forEach(f=>f({peers}))},8)};
const link=()=>{const u=cl.some(c=>c.connected);if(u!==up){up=u;onC.forEach(f=>f(u));if(u)dirty=true}};
const got=(t,b)=>{const i=t.slice(T0.length);if(i===id||!t.startsWith(T0)||b.length>6000)return;let d;try{d=JSON.parse(b.toString())}catch(e){return}if(!d||typeof d!=='object')return;
 if(d.bye){if(P.delete(i))fire();return}if(!Number.isFinite(d.n)||!d.p||typeof d.p!=='object')return;const p=P.get(i);if(p&&d.n<=p.n)return;if(!p&&P.size>7)return;if(!p)last=0;
 P.set(i,{n:d.n,t:Date.now(),e:{peer:i,isMe:false,sameTab:false,kind:'viewer',presence:d.p}});fire()};
const send=()=>{const now=Date.now();if(now-last<(P.size&&dirty?45:P.size?1500:1000))return;last=now;dirty=false;const b=JSON.stringify({n:++n,p:me.presence});for(const c of cl)if(c.connected&&!(c.stream?.writableLength>40000))c.publish(T0+id,b)};
function go(){for(const u of SV){const c=mqtt.connect(u,{clientId:'bs_'+rn(14),keepalive:20,reconnectPeriod:2500,connectTimeout:8000,clean:true,queueQoSZero:false,will:{topic:T0+id,payload:'{"bye":1}',qos:0}});c.on('connect',()=>{c.subscribe(T0+'+');link()});c.on('close',link);c.on('error',()=>{});c.on('message',got);cl.push(c)}
 setInterval(()=>{const now=Date.now();let x=false;for(const[i,p]of P)if(now-p.t>7000){P.delete(i);x=true}if(x)fire();send()},500);
 addEventListener('pagehide',()=>{for(const c of cl)if(c.connected)c.publish(T0+id,'{"bye":1}')});addEventListener('pageshow',e=>{if(e.persisted)dirty=true})}
const room={presence:async p=>{const m={...me.presence,...p};for(const k in m)if(m[k]===null)delete m[k];me={...me,presence:m};dirty=true;send()},onPeers:f=>{onP.push(f);fire()},onConnection:f=>{onC.push(f);if(up!==null)setTimeout(()=>f(up),0)},connected:()=>!!up};
window.claude={use:async k=>k==='room'&&window.mqtt?room:null};if(window.mqtt)go()})();
