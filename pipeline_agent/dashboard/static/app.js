// datAutonomic: the small behaviour every page shares. Each page works without it.
(function(){
function q(s,r){return (r||document).querySelector(s)}
function qa(s,r){return Array.prototype.slice.call((r||document).querySelectorAll(s))}
document.addEventListener('click',function(ev){
  var s=ev.target.closest('[data-switch]');
  if(s){q('.side').classList.toggle('open');return}
  if(!ev.target.closest('.pop')){var sd=q('.side'); if(sd) sd.classList.remove('open')}
  var m=ev.target.closest('a[data-more]');
  if(m){ev.preventDefault();if(m.hasAttribute('data-confirm')&&!confirm(m.getAttribute('data-confirm')))return;more(m);return}
  var tr=ev.target.closest('tr[data-href]');
  if(tr&&!ev.target.closest('a,button,summary,input,select,textarea,form')){location.href=tr.getAttribute('data-href');return}
  var cp=ev.target.closest('[data-copy]');
  if(cp){ev.preventDefault();navigator.clipboard&&navigator.clipboard.writeText(cp.getAttribute('data-copy'));cp.textContent='Copied';return}
  var th=ev.target.closest('th[data-sort]');
  if(th){sortBy(th)}
});
function part(href,id){var u=new URL(href,location.href);u.searchParams.set('part',id);return u.toString()}
function more(a){
  var id=a.getAttribute('data-more'),box=a.closest('.loadmore');a.classList.add('busy');
  box.querySelectorAll('a').forEach(function(x){x.classList.add('busy')});
  fetch(part(a.href,id),{cache:'no-store'}).then(function(r){return r.text()}).then(function(html){
    var list=document.getElementById(id),t=document.createElement('div');t.innerHTML=html;
    var target=q('.rows',list)||q('tbody',list)||list;
    var nb=q('.loadmore',t);if(nb)nb.parentNode.removeChild(nb);
    if(target.tagName==='TBODY'){var tb=q('tbody',t);if(tb){while(tb.firstChild)target.appendChild(tb.firstChild)}}
    else{while(t.firstChild)target.appendChild(t.firstChild)}
    if(nb){box.parentNode.replaceChild(nb,box)}else{box.parentNode.removeChild(box)}
    list.setAttribute('data-grown','');                      /* a page that updates itself keeps these rows (X7) */
  }).catch(function(){location.href=a.href});
}
var timer=null;
function filt(f){
  var id=f.getAttribute('data-filter'),u=new URL(f.action,location.href),d=new FormData(f);
  d.forEach(function(v,k){if(v!=='')u.searchParams.set(k,v)});
  var shown=new URL(u.toString());history.replaceState(null,'',shown.pathname+shown.search);
  fetch(part(u.toString(),id),{cache:'no-store'}).then(function(r){return r.text()}).then(function(html){
    var old=document.getElementById(id);if(!old)return;var t=document.createElement('div');t.innerHTML=html;
    var fresh=t.firstElementChild;if(fresh)old.parentNode.replaceChild(fresh,old);
  });
}
document.addEventListener('change',function(ev){var f=ev.target.closest('form[data-filter]');if(f)filt(f)});
document.addEventListener('input',function(ev){var f=ev.target.closest('form[data-filter]');
  if(f&&ev.target.type==='search'){clearTimeout(timer);timer=setTimeout(function(){filt(f)},250)}});
document.addEventListener('submit',function(ev){var f=ev.target.closest('form[data-filter]');if(f){ev.preventDefault();filt(f)}});
// a button that removes or discards something asks first (the page still works without it)
document.addEventListener('submit',function(ev){var b=ev.submitter;if(b&&b.hasAttribute('data-confirm')&&!confirm(b.getAttribute('data-confirm')))ev.preventDefault()});
// a decision that takes a while says that it is working (X6): the pressed button, and a line when it is long
document.addEventListener('submit',function(ev){
  var f=ev.target,b=ev.submitter;
  if(ev.defaultPrevented||(f.getAttribute('method')||'').toLowerCase()!=='post'||!b||b.value==='csv'||f.target==='_blank')return;
  setTimeout(function(){
    if(ev.defaultPrevented)return;
    b.setAttribute('data-was',b.textContent);b.textContent='Working…';b.disabled=true;b.setAttribute('aria-busy','true');
    f._slow=setTimeout(function(){var p=document.createElement('p');p.className='faint';p.setAttribute('role','status');
      p.setAttribute('data-working','');
      p.textContent='This is still running: a change is tried on all your data first, which can take a few minutes. You can open another page meanwhile; it goes on.';
      (b.closest('form')||f).appendChild(p)},3000);
  },0);
});
window.addEventListener('pageshow',function(ev){if(!ev.persisted)return;qa('button[data-was]').forEach(function(b){
  b.textContent=b.getAttribute('data-was');b.removeAttribute('data-was');b.disabled=false;b.removeAttribute('aria-busy')});
  qa('p[data-working]').forEach(function(p){p.parentNode.removeChild(p)})});
function sortBy(th){
  var table=th.closest('table'),tb=q('tbody',table),i=Array.prototype.indexOf.call(th.parentNode.children,th);
  var dir=th.getAttribute('data-dir')==='asc'?'desc':'asc';qa('th',table).forEach(function(x){x.removeAttribute('data-dir')});th.setAttribute('data-dir',dir);
  var rows=qa('tr',tb);rows.sort(function(a,b){
    var x=(a.children[i]||{}).textContent||'',y=(b.children[i]||{}).textContent||'';
    var nx=parseFloat(x.replace(/[^0-9.\-]/g,'')),ny=parseFloat(y.replace(/[^0-9.\-]/g,''));
    var c=(!isNaN(nx)&&!isNaN(ny))?nx-ny:x.localeCompare(y);return dir==='asc'?c:-c});
  rows.forEach(function(r){tb.appendChild(r)});
}
function tok(n){return getComputedStyle(document.documentElement).getPropertyValue(n).trim()}
function charts(){
  if(!window.Chart)return;
  var tone={accent:'--accent',ok:'--ok-solid',warn:'--warn-solid',bad:'--bad-solid',mute:'--surface-3',biz:'--biz'};
  Chart.defaults.font.family=getComputedStyle(document.body).fontFamily;Chart.defaults.font.size=11;
  Chart.defaults.color=tok('--ink-3');Chart.defaults.borderColor=tok('--line');
  qa('canvas[data-chart]').forEach(function(c){
    var s=JSON.parse(c.getAttribute('data-chart')),line=s.kind==='line';
    new Chart(c,{type:line?'line':'bar',data:{labels:s.labels,datasets:s.series.map(function(x){var col=tok(tone[x.tone||'accent']);
      return {label:x.name,data:x.values,backgroundColor:line?col+'22':col,borderColor:col,borderWidth:line?2:0,pointRadius:line?2:0,
        fill:line&&s.series.length===1,tension:.25,borderRadius:3,maxBarThickness:28,spanGaps:true}})},
      options:{responsive:true,maintainAspectRatio:false,animation:false,interaction:{mode:'index',intersect:false},
        plugins:{legend:{display:s.series.length>1,position:'bottom',labels:{boxWidth:9,boxHeight:9,usePointStyle:true}},
          tooltip:{callbacks:{label:function(x){return x.dataset.label+': '+(x.formattedValue)+(s.unit?' '+s.unit:'')}}}},
        scales:{x:{stacked:s.stacked,grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:8}},
          y:{stacked:s.stacked,beginAtZero:true,grid:{color:tok('--line')},ticks:{maxTicksLimit:5}}}}});
  });
}
function chartsWhenReady(){if(!q('canvas[data-chart]'))return;
  if(window.Chart){charts();return}
  var sc=document.createElement('script');sc.src='/static/chart.umd.min.js';sc.onload=charts;document.head.appendChild(sc)}
if(document.readyState!=='loading')chartsWhenReady();else document.addEventListener('DOMContentLoaded',chartsWhenReady);
})();
// tabs inside a page that switch panes without a new address (Home's Activity card)
document.addEventListener('click',function(ev){
  var t=ev.target.closest('[data-tabs] .tabs a[data-pane-tab]');if(!t)return;ev.preventDefault();
  var host=t.closest('[data-tabs]'),i=Array.prototype.indexOf.call(t.parentNode.children,t);
  Array.prototype.forEach.call(t.parentNode.children,function(a){a.classList.toggle('on',a===t)});
  host.querySelectorAll(':scope>[data-pane]').forEach(function(p,j){p.hidden=(j!==i)});
  var link=host.closest('.card').querySelector('[data-follow]');if(link&&t.getAttribute('data-follow'))link.href=t.getAttribute('data-follow');
});
/* a rule's choice is saved as soon as it is picked (form[data-autosubmit]) */
document.addEventListener('change',function(ev){var f=ev.target.closest('form[data-autosubmit]');if(f&&ev.target.tagName==='SELECT')f.submit()});
/* New pipeline (D21): the three steps follow what is filled in; the id follows the name until edited */
(function(){var f=document.querySelector('form[data-newpipe]');if(!f)return;
  var pid=f.querySelector('[data-pid]'),nm=f.querySelector('[data-name]'),pr=f.querySelector('[data-prompt]'),touched=!!pid.value;
  function slug(s){return (s||'').toLowerCase().replace(/[^a-z0-9]+/g,'_').replace(/^_+|_+$/g,'').replace(/^[^a-z]+/,'').slice(0,48)}
  function upd(){var boxes=f.querySelectorAll('input[name=source]:checked'),keys=[].map.call(boxes,function(b){return b.value});
    var c=document.querySelector('[data-picked]');if(c)c.textContent=keys.length+' selected';
    var s=f.querySelector('[data-rv=src]');if(s)s.textContent=keys.length?keys.join(', '):'choose at least one source';
    if(!touched&&!nm.value&&keys.length){pid.value=boxes[0].getAttribute('data-suggest')||''}
    var p=f.querySelector('[data-rv=pid]');if(p)p.textContent=pid.value||'the new table';
    var at=!keys.length?1:(!pid.value||!pr.value.trim())?2:3;
    document.querySelectorAll('[data-steps] .step').forEach(function(li){var n=+li.getAttribute('data-step');
      li.classList.toggle('on',n===at);li.classList.toggle('done',n<at)})}
  nm.addEventListener('input',function(){if(!touched)pid.value=slug(nm.value);upd()});
  pid.addEventListener('input',function(){touched=true;upd()});
  f.addEventListener('change',upd);pr.addEventListener('input',upd);
  var find=document.querySelector('[data-srcfind]');
  if(find){find.addEventListener('input',function(){var v=find.value.toLowerCase();
    f.querySelectorAll('label.src').forEach(function(r){r.hidden=v&&r.getAttribute('data-key').indexOf(v)<0});
    if(v)f.querySelectorAll('details.grp,details.grp-more').forEach(function(d){d.open=true})});
    find.addEventListener('keydown',function(ev){if(ev.key==='Enter')ev.preventDefault()})}
  upd()})();
/* a link to a section of the page (a count box: "#columns") opens that section (brief X2) */
(function(){function openHash(){var id=location.hash.slice(1);if(!id)return;var el=document.getElementById(id);if(!el)return;
  if(el.tagName==='DETAILS')el.open=true}
  window.addEventListener('hashchange',openHash);if(document.readyState!=='loading')openHash();else document.addEventListener('DOMContentLoaded',openHash)})();
/* D19: policy changes are held until "Save changes"; the bar says how many and which; Discard puts
   every choice back; "changed from default · reset" puts one rule back to its default (held too) */
(function(){
  var f=document.getElementById('policyform'),bar=document.getElementById('savebar');if(!f||!bar)return;
  function sels(){return Array.prototype.slice.call(document.querySelectorAll('select[form=policyform]'))}
  function resets(){return Array.prototype.slice.call(f.querySelectorAll('input[name=reset]'))}
  function name(s){return (s.getAttribute('aria-label')||'').replace('What the system does: ','')}
  function upd(){
    var ch=[],rs=resets().map(function(i){return i.value});
    sels().forEach(function(s){var kind=s.name.slice(2),c=s.value!==s.getAttribute('data-was')||rs.indexOf(kind)>=0;
      var row=s.closest('.row');if(row)row.classList.toggle('changed',c);
      if(c)ch.push(name(s)+' → '+s.options[s.selectedIndex].text+(rs.indexOf(kind)>=0?' (default)':''))});
    bar.hidden=!ch.length;
    bar.querySelector('.n').textContent=ch.length+' unsaved change'+(ch.length===1?'':'s');
    bar.querySelector('.what').textContent=ch.slice(0,2).join(' · ')+(ch.length>2?' · and '+(ch.length-2)+' more':'');
  }
  document.addEventListener('change',function(ev){if(ev.target.matches&&ev.target.matches('select[form=policyform]')){
    var kind=ev.target.name.slice(2);resets().forEach(function(i){if(i.value===kind)i.remove()});upd()}});
  document.addEventListener('click',function(ev){
    var r=ev.target.closest&&ev.target.closest('[data-reset]');
    if(r){ev.preventDefault();var s=document.querySelector('select[name="t:'+r.value+'"]');if(!s)return;
      s.value=r.getAttribute('data-default');
      if(!resets().some(function(i){return i.value===r.value})){var i=document.createElement('input');i.type='hidden';i.name='reset';i.value=r.value;f.appendChild(i)}
      upd();return}
    if(ev.target.closest&&ev.target.closest('[data-discard]')){ev.preventDefault();
      sels().forEach(function(s){s.value=s.getAttribute('data-was')});resets().forEach(function(i){i.remove()});upd()}
  });
  f.addEventListener('submit',function(){f._saving=true});
  window.addEventListener('beforeunload',function(ev){if(!bar.hidden&&!f._saving){ev.preventDefault();ev.returnValue=''}});
})();
// the assistant (brief X2, stage 3): "Ask" opens the panel; it stays open from page to page (this tab)
(function(){
  var box=document.getElementById('asst'),app=document.querySelector('.app');
  if(!box||!app||!window.fetch)return;
  function qa(s,r){return Array.prototype.slice.call((r||document).querySelectorAll(s))}
  var body=document.getElementById('asst-body'),form=document.getElementById('asst-form'),ta=form&&form.querySelector('textarea');
  var key='pa-asst',conv=box.getAttribute('data-c')||sessionStorage.getItem(key+'-c')||'';
  var startedOpen=!box.hidden;
  function setC(c){if(c){conv=c;sessionStorage.setItem(key+'-c',c);qa('input[name=c]',box).forEach(function(i){i.value=c})}}
  function load(){return fetch('/assistant/body?c='+encodeURIComponent(conv),{headers:{Accept:'application/json'}})
    .then(function(r){return r.json()}).then(function(d){setC(d.c);body.innerHTML=d.html;body.scrollTop=body.scrollHeight})}
  function open(){box.hidden=false;app.classList.add('with-asst');sessionStorage.setItem(key,'1');load();if(ta)ta.focus()}
  function shut(){box.hidden=true;app.classList.remove('with-asst');sessionStorage.removeItem(key);var b=document.getElementById('ask-open');if(b)b.focus()}
  function post(url,data){
    var think=document.createElement('div');think.className='think';think.setAttribute('role','status');
    think.innerHTML='<span class="spin" aria-hidden="true"></span>Looking at your data…';
    var t0=Date.now();body.appendChild(think);body.scrollTop=body.scrollHeight;
    var fd=new URLSearchParams();Object.keys(data).forEach(function(k){fd.append(k,data[k])});fd.append('c',conv);
    return fetch(url,{method:'POST',headers:{Accept:'application/json','Content-Type':'application/x-www-form-urlencoded'},body:fd.toString()})
      .then(function(r){return r.json()}).then(function(d){
        setC(d.c);if(d.go){sessionStorage.removeItem(key);location.href=d.go;return}   // a page to work on: the panel does not cover it
        if(d.html)body.innerHTML=d.html;
        if(d.error){var n=document.createElement('div');n.className='note warn';n.setAttribute('role','alert');n.textContent=d.error;body.appendChild(n)}
        body.setAttribute('data-ms',String(Date.now()-t0));body.scrollTop=body.scrollHeight})
      .catch(function(){think.textContent='It could not be reached. Try again.'});
  }
  function ask(text){text=(text||'').trim();if(!text)return;
    var qd=document.createElement('div');qd.className='q';qd.textContent=text;
    var sg=body.querySelector('.sugg');if(sg){body.innerHTML=''}
    body.appendChild(qd);if(ta)ta.value='';post('/assistant/ask',{q:text})}
  document.addEventListener('click',function(ev){
    var b=ev.target.closest('#ask-open');
    if(b){ev.preventDefault();if(box.hidden)open();else shut();return}
    if(ev.target.closest('#asst-close')){ev.preventDefault();if(startedOpen&&location.pathname==='/assistant'){location.href=ev.target.closest('a').href;return}shut();return}
    var s=ev.target.closest('.asst [data-ask]');
    if(s){ev.preventDefault();ask(s.getAttribute('data-ask'));return}
  });
  document.addEventListener('keydown',function(ev){if(ev.key==='Escape'&&!box.hidden&&box.contains(document.activeElement))shut()});
  if(form){form.addEventListener('submit',function(ev){ev.preventDefault();ask(ta.value)});
    ta.addEventListener('keydown',function(ev){if(ev.key==='Enter'&&!ev.shiftKey){ev.preventDefault();ask(ta.value)}});
    ta.addEventListener('input',function(){ta.style.height='auto';ta.style.height=Math.min(ta.scrollHeight,120)+'px'})}
  body.addEventListener('submit',function(ev){var f=ev.target.closest('form[data-asst]');if(!f)return;ev.preventDefault();
    var btn=ev.submitter||f.querySelector('button[name=do]');
    qa('button',f).forEach(function(x){x.disabled=true});
    post(f.getAttribute('action'),{card:f.querySelector('input[name=card]').value,'do':btn?btn.value:'confirm'})});
  if(startedOpen){setC(conv);app.classList.add('with-asst');var u=new URL(location.href);if(u.searchParams.get('q')&&ta)ta.focus()}
  else if(sessionStorage.getItem(key)==='1'){open()}
})();

/* zoom on the "How tables relate" map (brief X3, 1.7): the drawing's viewBox is changed; nothing else.
   Buttons zoom in, out and fit; Ctrl/Cmd + wheel zooms at the pointer (a plain wheel scrolls the page);
   drag pans; two fingers pinch; + - 0 and the arrows work when the map has the focus. */
(function(){
function setup(box){
  var view=box.querySelector('.zview'),svg=view&&view.querySelector('svg');if(!svg)return;
  var b=svg.getAttribute('viewBox').split(/[ ,]+/).map(Number),W=b[2],H=b[3],MAX=6;
  var st={s:1,x:0,y:0};
  function draw(){
    var w=W/st.s,h=H/st.s;st.x=Math.max(0,Math.min(W-w,st.x));st.y=Math.max(0,Math.min(H-h,st.y));
    svg.setAttribute('viewBox',st.x.toFixed(1)+' '+st.y.toFixed(1)+' '+w.toFixed(1)+' '+h.toFixed(1));
    view.classList.toggle('zoomed',st.s>1.001);box.setAttribute('data-scale',st.s.toFixed(3));
  }
  function zoom(f,cx,cy){   /* cx, cy: the point that stays put, as a share of the view (0..1) */
    var ns=Math.max(1,Math.min(MAX,st.s*f));if(ns===st.s)return;
    var w=W/st.s,h=H/st.s,px=st.x+w*(cx==null?.5:cx),py=st.y+h*(cy==null?.5:cy);
    st.s=ns;st.x=px-(W/ns)*(cx==null?.5:cx);st.y=py-(H/ns)*(cy==null?.5:cy);draw();
  }
  function fit(){st={s:1,x:0,y:0};draw()}
  function pan(dx,dy){var r=view.getBoundingClientRect();st.x-=dx*(W/st.s)/r.width;st.y-=dy*(H/st.s)/r.height;draw()}
  box.addEventListener('click',function(ev){var z=ev.target.closest('[data-z]');if(!z)return;
    var k=z.getAttribute('data-z');if(k==='in')zoom(1.4);else if(k==='out')zoom(1/1.4);else fit()});
  view.addEventListener('wheel',function(ev){
    if(!(ev.ctrlKey||ev.metaKey))return;                 /* a plain scroll is the page's */
    ev.preventDefault();var r=view.getBoundingClientRect();
    zoom(Math.exp(-ev.deltaY*0.0025),(ev.clientX-r.left)/r.width,(ev.clientY-r.top)/r.height)},{passive:false});
  view.addEventListener('keydown',function(ev){
    var k=ev.key,step=40;
    if(k==='+'||k==='='){zoom(1.4)}else if(k==='-'||k==='_'){zoom(1/1.4)}else if(k==='0'){fit()}
    else if(k==='ArrowLeft'&&st.s>1){pan(step,0)}else if(k==='ArrowRight'&&st.s>1){pan(-step,0)}
    else if(k==='ArrowUp'&&st.s>1){pan(0,step)}else if(k==='ArrowDown'&&st.s>1){pan(0,-step)}else return;
    ev.preventDefault()});
  var pts={},start=null,moved=false,pinch=null;
  view.addEventListener('pointerdown',function(ev){
    pts[ev.pointerId]={x:ev.clientX,y:ev.clientY};var ids=Object.keys(pts);
    if(ids.length===2){var a=pts[ids[0]],c=pts[ids[1]];pinch={d:Math.hypot(a.x-c.x,a.y-c.y),s:st.s};start=null}
    else if(st.s>1){start={x:ev.clientX,y:ev.clientY};moved=false}
  });
  view.addEventListener('pointermove',function(ev){
    if(!pts[ev.pointerId])return;pts[ev.pointerId]={x:ev.clientX,y:ev.clientY};var ids=Object.keys(pts);
    if(pinch&&ids.length===2){var a=pts[ids[0]],c=pts[ids[1]],r=view.getBoundingClientRect();
      var f=(pinch.s*Math.hypot(a.x-c.x,a.y-c.y)/pinch.d)/st.s;zoom(f,((a.x+c.x)/2-r.left)/r.width,((a.y+c.y)/2-r.top)/r.height);return}
    if(start){var dx=ev.clientX-start.x,dy=ev.clientY-start.y;
      if(!moved&&Math.hypot(dx,dy)>4){moved=true;view.classList.add('dragging');try{view.setPointerCapture(ev.pointerId)}catch(e){}}
      if(moved){pan(dx,dy);start={x:ev.clientX,y:ev.clientY}}}
  });
  function up(ev){delete pts[ev.pointerId];if(Object.keys(pts).length<2)pinch=null;
    if(start&&!Object.keys(pts).length){start=null;view.classList.remove('dragging')}}
  view.addEventListener('pointerup',up);view.addEventListener('pointercancel',up);
  /* a drag is not a click on the box under it */
  view.addEventListener('click',function(ev){if(moved){ev.preventDefault();ev.stopPropagation();moved=false}},true);
  draw();
}
function all(){Array.prototype.forEach.call(document.querySelectorAll('[data-zoom]'),setup)}
if(document.readyState!=='loading')all();else document.addEventListener('DOMContentLoaded',all);

// the setup's "What do you want to see?" (brief X4, 3.1): an answer and "Skip for now" exclude each
// other. Ticking a question or typing unticks Skip; ticking Skip greys the answers. The server decides
// the same way without this: an answer always wins over a skip.
(function(){
  function q(s,r){return (r||document).querySelector(s)}
  function qa(s,r){return Array.prototype.slice.call((r||document).querySelectorAll(s))}
  var box=document.getElementById('setup-see'); if(!box) return;
  var skip=q('input[name="see_skip"]',box), text=q('#see-text',box), picks=qa('input[name="see_q"]',box);
  if(!skip) return;
  function grey(){var on=skip.checked;box.classList.toggle('skipping',on);
    picks.forEach(function(x){x.disabled=on});if(text)text.disabled=on}
  function answered(){if(skip.checked){skip.checked=false;grey()}}
  picks.forEach(function(x){x.addEventListener('change',function(){if(x.checked)answered()})});
  if(text)text.addEventListener('input',function(){if(text.value.trim())answered()});
  skip.addEventListener('change',grey);
  grey();
})();

// the setup (brief X6): every field of a form with data-draft is kept as it changes, so a reload, a
// restart or another button never loses it; and the page is read again when the work behind it is done.
(function(){
  function q(s,r){return (r||document).querySelector(s)}
  function qa(s,r){return Array.prototype.slice.call((r||document).querySelectorAll(s))}
  var forms=qa('form[data-draft]'),waiting={};
  function body(f){var b=new URLSearchParams();b.set('_form',f.getAttribute('data-draft'));
    Array.prototype.forEach.call(f.elements,function(x){
      if(!x.name||x.name==='key_file'||/^(submit|button|file|password)$/.test(x.type))return;
      if(/^(radio|checkbox)$/.test(x.type)&&!x.checked)return;
      b.append(x.name,x.value)});return b}
  function keep(f){var k=f.getAttribute('data-draft');delete waiting[k];
    return fetch('/setup/draft',{method:'POST',body:body(f),keepalive:true}).then(function(){if(k==='dec')lines()}).catch(function(){})}
  function lines(){                                   // what each decision says now, in the server's words
    fetch(location.href,{cache:'no-store'}).then(function(r){return r.text()}).then(function(t){
      var d=new DOMParser().parseFromString(t,'text/html');
      qa('[data-decision]').forEach(function(x){var n=d.getElementById(x.id),a=n&&q('summary .sub',n),b=q('summary .sub',x);if(a&&b)b.textContent=a.textContent})}).catch(function(){})}
  function flush(but){Object.keys(waiting).forEach(function(k){var w=waiting[k];clearTimeout(w.t);delete waiting[k];
    if(w.f!==but&&navigator.sendBeacon)navigator.sendBeacon('/setup/draft',body(w.f))})}
  function changed(ev){var f=ev.target.form;if(!f||forms.indexOf(f)<0)return;var k=f.getAttribute('data-draft');
    if(waiting[k])clearTimeout(waiting[k].t);waiting[k]={f:f,t:setTimeout(function(){keep(f)},350)}}
  if(forms.length){document.addEventListener('input',changed);document.addEventListener('change',changed);
    document.addEventListener('submit',function(ev){flush(ev.target)});window.addEventListener('pagehide',function(){flush()})}
  var log=document.getElementById('setup-log'),on=q('#setup-sources tr.on'),box=document.getElementById('setup-sources');
  if(log){                                            // the newest message is in view (brief X7), also once the font has come
    var end=function(){log.scrollTop=log.scrollHeight},mine=false;
    ['wheel','touchstart','keydown','pointerdown'].forEach(function(n){log.addEventListener(n,function(){mine=true},{passive:true})});
    end();if(document.fonts&&document.fonts.ready)document.fonts.ready.then(function(){if(!mine)end()})}
  if(on&&box)box.scrollTop=Math.max(0,on.offsetTop-box.clientHeight/2);
  var live=q('[data-setup]');
  if(live&&live.hasAttribute('data-busy'))(function tick(){setTimeout(function(){
    if(document.hidden)return tick();
    fetch(location.href,{cache:'no-store'}).then(function(r){return r.ok?r.text():null}).then(function(t){
      var n=t&&new DOMParser().parseFromString(t,'text/html').querySelector('[data-setup]');
      if(!n||n.getAttribute('data-setup')===live.getAttribute('data-setup'))return tick();
      (function go(){var a=document.activeElement;          // never under the hands of somebody typing
        if(a&&/^(TEXTAREA|INPUT)$/.test(a.tagName)&&!/^(radio|checkbox)$/.test(a.type))return setTimeout(go,1500);
        flush();setTimeout(function(){location.reload()},150)})();
    }).catch(tick)},4000)})();
})();
})();

/* A page keeps itself current (brief X7, part 2). Every 10 seconds it asks /fresh, which answers in a few
   milliseconds, whether what it was made from has changed; only then it reads itself again and changes the
   parts that differ. Nothing is reloaded: what a person typed, ticked, opened or loaded more of stays, and so
   does the place they are at. A hidden tab asks nothing. Pages that do not update themselves (no [data-live])
   take only the bell, the counts and "Checked ... ago". */
(function(){
  var EVERY=10000,region=document.querySelector('[data-live]'),body=document.body,at=0,timer=null,left=false,asking=false;
  if(!window.fetch||!window.DOMParser||!document.querySelector('.app')||!body.hasAttribute('data-version'))return;
  var seen=body.getAttribute('data-version');
  function qa(s,r){return Array.prototype.slice.call((r||document).querySelectorAll(s))}
  function txt(n,s){var x=n.querySelector(s);return x?x.textContent.trim():''}
  function typed(x){                                           /* a field the person changed or is in */
    if(x===document.activeElement&&/^(INPUT|TEXTAREA|SELECT)$/.test(x.tagName))return true;
    if(x.tagName==='TEXTAREA')return x.value!==x.defaultValue;
    if(x.tagName==='SELECT')return Array.prototype.some.call(x.options,function(o){return o.selected!==o.defaultSelected})&&Array.prototype.some.call(x.options,function(o){return o.defaultSelected});
    if(x.tagName==='INPUT')return /^(checkbox|radio)$/.test(x.type)?x.checked!==x.defaultChecked:x.type!=='hidden'&&x.value!==x.defaultValue;
    return false}
  function held(n){return n.nodeType===1&&(typed(n)||n.getAttribute('aria-busy')==='true'||qa('input,textarea,select',n).some(typed)||!!n.querySelector('[aria-busy=true]'))}
  function opened(n){return n.nodeType===1&&n.tagName==='DETAILS'&&n.open&&!n.classList.contains('sect')}
  var NAMES=['id','data-need','data-card','data-low','data-working','data-dashboard','data-line','data-chart','data-v','data-href','data-check'];
  function key(n){                                             /* which thing this part of the page is about */
    if(n.nodeType!==1)return '#'+n.nodeType;
    for(var i=0;i<NAMES.length;i++){var v=n.getAttribute(NAMES[i]);if(v)return n.tagName+NAMES[i]+v}
    if(n.tagName==='DETAILS'){var s=n.querySelector('summary');return 'D'+(s?txt(s,'.tm')+'|'+(txt(s,'.ttl')||s.textContent.trim()):'')}
    if(n.classList.contains('row'))return 'R'+(n.getAttribute('href')||'')+txt(n,'.tm')+'|'+txt(n,'.ttl');
    if(n.classList.contains('card'))return 'C'+txt(n,'h2');
    if(n.classList.contains('day'))return 'B'+n.textContent;
    if(n.tagName==='FORM')return 'F'+n.getAttribute('action')+qa('input[type=hidden]',n).map(function(x){return x.name==='back'?'':x.value}).join('|');
    return n.tagName}
  function mine(o,name){                                       /* what the person or this script set on it */
    if(name==='open')return o.tagName==='DETAILS';
    if(name==='class'||name==='hidden')return o.hasAttribute('data-pane')||o.hasAttribute('data-pane-tab');
    if(name==='href')return (o.hasAttribute('data-follow')&&!o.hasAttribute('data-pane-tab'))||o.hasAttribute('data-more');
    return name==='data-grown'||name==='data-ct'}             /* data-ct: the mark of tools/ui_clickthrough.py */
  function patch(o,n){
    if(o.isEqualNode(n))return;
    if(o.nodeType!==1){if(o.nodeValue!==n.nodeValue)o.nodeValue=n.nodeValue;return}
    if(o.tagName==='CANVAS'||typed(o))return;
    if(o.tagName==='FORM'&&held(o)){left=true;return}           /* a form somebody is filling in stays as it is */
    Array.prototype.slice.call(n.attributes).forEach(function(a){if(!mine(o,a.name)&&o.getAttribute(a.name)!==a.value)o.setAttribute(a.name,a.value)});
    Array.prototype.slice.call(o.attributes).forEach(function(a){if(!mine(o,a.name)&&!n.hasAttribute(a.name))o.removeAttribute(a.name)});
    var have={},kids=Array.prototype.slice.call(o.childNodes),plan=[];
    kids.forEach(function(x){var k=key(x);(have[k]=have[k]||[]).push(x)});
    Array.prototype.slice.call(n.childNodes).forEach(function(x){var q=have[key(x)];plan.push([q&&q.length?q.shift():null,x])});
    Object.keys(have).forEach(function(k){have[k].forEach(function(x){
      if(x.id==='flash')return;                                /* what the last button said stays until the page is left */
      if(held(x)||opened(x)||(x.nodeType===1&&qa('details[open]:not(.sect)',x).length)){left=true;return}
      o.removeChild(x)})});
    var here=o.firstChild;
    plan.forEach(function(p){
      while(here&&here!==p[0]&&!plan.some(function(q){return q[0]===here}))here=here.nextSibling;    /* one kept back */
      if(!p[0]){o.insertBefore(document.importNode(p[1],true),here);return}
      if(p[0]===here)here=here.nextSibling;else o.insertBefore(p[0],here);
      patch(p[0],p[1])})}
  function frame(doc){                                         /* the bell, the counts and the pill of every page */
    qa('.nav a').forEach(function(a){var n=doc.querySelector('.nav a[href="'+a.getAttribute('href')+'"]');if(!n)return;
      var x=a.querySelector('.ct'),y=n.querySelector('.ct');
      if(x&&!y)x.parentNode.removeChild(x);else if(y&&!x)a.appendChild(document.importNode(y,true));else if(x&&y&&x.textContent!==y.textContent)x.textContent=y.textContent});
    var o=document.querySelector('.top'),n=doc.querySelector('.top');if(o&&n)patch(o,n)}
  function address(){                                          /* this page, with as many rows as the person has loaded */
    var u=new URL(location.href),g=document.querySelector('[data-list][data-grown]');u.hash='';
    if(g){var c=qa('.rows > *',g).filter(function(x){return !x.classList.contains('day')}).length;
      if(c>200)u.searchParams.set('all','1');else u.searchParams.set('limit',String(c))}
    return u.toString()}
  function anchor(){                                           /* what is at the top of the window stays there */
    if(!region||window.scrollY<4)return null;
    var x=qa('.card,.need,.row,.day,.setting,p,tr',region).filter(function(e){var r=e.getBoundingClientRect();return r.height&&r.top>=60&&r.top<innerHeight})[0];
    return x?[x,x.getBoundingClientRect().top]:null}
  function read(v){
    return fetch(region?address():'/fresh/frame',{cache:'no-store',headers:{'X-Refresh':'1'}}).then(function(r){return r.ok&&!r.redirected?r.text():null}).then(function(html){
      if(!html)return;
      var doc=new DOMParser().parseFromString(html,'text/html'),n=doc.querySelector('[data-live]');
      frame(doc);
      if(region&&n){left=false;var a=anchor(),y=window.scrollY;patch(region,n);
        if(a&&a[0].isConnected){var d=a[0].getBoundingClientRect().top-a[1];if(Math.abs(d)>1)window.scrollBy(0,d)}
        else if(window.scrollY!==y)window.scrollTo(0,y)}
      seen=doc.body.getAttribute('data-version')||v;body.setAttribute('data-version',seen);body.setAttribute('data-updated',String(Date.now()))})}
  function tick(){
    clearTimeout(timer);
    if(document.hidden||asking)return;                         /* asked again when the tab is looked at */
    if(document.querySelector('main [aria-busy=true]'))return later();
    asking=true;at=Date.now();
    fetch('/fresh',{cache:'no-store'}).then(function(r){return r.ok?r.json():null}).then(function(d){
      if(!d)return;
      var p=document.querySelector('[data-checked]'),turned=p&&d.checked&&p.textContent!==d.checked;
      if(turned)p.textContent=d.checked;
      if(d.v!==seen||left||(turned&&region))return read(d.v)
    }).catch(function(){}).then(function(){asking=false;later()})}
  function later(){clearTimeout(timer);timer=setTimeout(tick,EVERY)}
  document.addEventListener('visibilitychange',function(){if(!document.hidden){if(Date.now()-at>=EVERY)tick();else later()}});
  later();
})();
