// Integration check with a disposable database prepared by live_postgres_synthetic.
const assert = require('node:assert/strict');
const {spawn} = require('node:child_process');
const {createServer} = require('node:http');
const {once} = require('node:events');
const fs = require('node:fs');
const delay = ms => new Promise(resolve => setTimeout(resolve,ms));

async function main() {
  const pg = process.env.DEFNEX_SYNTHETIC_TEST_PG;
  assert(pg, 'Set DEFNEX_SYNTHETIC_TEST_PG to the prepared PostgreSQL fixture.');
  const llm = createServer(async (req,res) => {
    let body = '';
    for await (const part of req) body += part;
    assert.equal(req.url,'/v1/chat/completions');
    assert.equal(req.headers.authorization,'Bearer fixture-token');
    assert.equal(JSON.parse(body).model,'fixture-model');
    assert(!/Private Name|full_name|private@|email|Secret/.test(body));
    res.end(JSON.stringify({choices:[{message:{content:JSON.stringify({f0:['Riva','Luna']})}}]}));
  });
  llm.listen(0,'127.0.0.1');
  await once(llm,'listening');
  const dir = fs.mkdtempSync(require('node:path').join(require('node:os').tmpdir(),'defnex-test-'));
  const config = dir + '/test.toml';
  const env = dir + '/test.env';
  fs.writeFileSync(config,'[databases.fixture]\nengine="postgres"\nconnection_string="${DEFNEX_SYNTHETIC_TEST_PG}"\n');
  const probe = createServer().listen(0,'127.0.0.1');
  await once(probe,'listening');
  const addr = '127.0.0.1:' + probe.address().port;
  await new Promise(resolve=>probe.close(resolve));
  const root = 'http://' + addr;
  const app = spawn('target/debug/defnex' + (process.platform==='win32'?'.exe':''),
    ['ui','--bind',addr,'--config',config,'--secrets',env],
    {windowsHide:true,stdio:'inherit',env:{...process.env,DEFNEX_AUTH_ENABLED:'true',DEFNEX_UI_USER:'fixture',DEFNEX_UI_ROLES:'{"local:fixture":"admin"}',DEFNEX_UI_PASSWORD:'test-only',DEFNEX_AUDIT_PATH:dir+'/audit.jsonl'}});
  let token;
  async function api(path,body) {
    const response = await fetch(root+'/api/synthetic/'+path,body===undefined?{headers:{Authorization:'Bearer '+token}}:{
      method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},body:JSON.stringify(body)
    });
    const data = await response.json();
    assert(response.ok,data.error || String(response.status));
    return data;
  }
  try {
    for (let i=0;i<100;i++) {
      if ((await fetch(root+'/healthz').catch(()=>null))?.ok) break;
      await delay(80);
    }
    const login=await fetch(root+'/api/auth/login',{method:'POST',headers:{'Content-Type':'application/json'},
      body: JSON.stringify({username:'fixture',password:'test-only'})});
    assert.equal(login.status,200);
    token=(await login.json()).token;
    const provider={name:'integration',protocol:'vllm',base_url:'http://127.0.0.1:'+llm.address().port+'/v1',
      token:'fixture-token',model:'fixture-model'};
    await api('providers/test',provider);
    await api('providers',provider);
    await api('providers/test',{profile:provider.name});
    assert(!JSON.stringify(await api('providers')).includes(provider.token));
    assert(!fs.readFileSync(dir+'/llms.toml','utf8').includes(provider.token));
    const request = {database_id:'fixture',schema:'public',table:'orders',rows:15001,seed:2,
      rules:['amount >= 6'],llm:provider.name};
    const {id} = await api('jobs',request);
    const status = async id => (await api('jobs')).find(j=>j.id===id);
    const wait = async (id,phase) => {
      let s;
      for (let i=0;i<500;i++) {
        s=await status(id);
        if (s.phase===phase) return;
        assert.notEqual(s.phase,'failed',s.error);
        await delay(70);
      }
      throw Error(JSON.stringify(s));
    };
    await api('jobs/'+id+'/pause',{});
    await wait(id,'paused');
    await api('jobs/'+id+'/resume',{});
    await wait(id,'ready');
    const [a,b] = await Promise.all([api('jobs/'+id),api('jobs/'+id)]);
    assert.deepEqual(a,b);
    assert.equal(a.tables[0].rows.length,request.rows);
    assert(a.tables[0].rows.every(r=>r.amount>=6));
    assert(a.tables[0].quality.columns.amount.score>0);
    assert(a.tables[1].statistics.email.protected);
    assert(a.tables[1].rows.every(r=>r.email.endsWith('@example.test')));
    await api('jobs/'+id+'/remove',{});
    const cancelled=await api('jobs',{...request,rows:500000,output_schema:'cancelled_fixture',summary_only:true});
    const cancelId=cancelled.id;
    for (let i=0;i<100;i++) {
      const s=await status(cancelId);
      assert.notEqual(s.phase,'failed',s.error);
      if(s.completed>0)break;
      await delay(30);
    }
    assert((await status(cancelId)).completed>0);
    await api('jobs/'+cancelId+'/pause',{});
    await wait(cancelId,'paused');
    await api('jobs/'+cancelId+'/cancel',{});
    await wait(cancelId,'cancelled');
    assert(!fs.readFileSync(dir+'/audit.jsonl','utf8').includes(provider.token));
    console.log('Synthetic HTTP integration checks passed');
  } finally {
    app.kill();
    llm.close();
    for (const file of ['test.toml','test.env','llms.toml','audit.jsonl']) {
      const p=dir+'/'+file;
      if (fs.existsSync(p)) fs.unlinkSync(p);
    }
    if (!fs.readdirSync(dir).length) fs.rmdirSync(dir);
  }
}
main().catch(err=>{console.error(err);process.exitCode=1;});
