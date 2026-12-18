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
