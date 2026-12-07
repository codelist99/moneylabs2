import { createReadStream, existsSync, statSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { dirname, extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash, createHmac, timingSafeEqual, randomBytes, scryptSync } from 'node:crypto';
import { upsertLead, addEvent, scheduleAutomations, one, many, run, ready } from './lib/database.mjs';
import { processDueMessages, sendPurchaseEmail } from './lib/automation.mjs';
import { getProduct, products } from './lib/products.mjs';
import { chargeOpaque, chargeProfile, createProfileFromTransaction, validateCustomerPaymentProfile, refundOrVoid, getTransactionDetails, getRecentRefundTransactions, getSettledTransactionDiagnostics } from './lib/authorize-net.mjs';
import { chargeToken, chargeVault, refundTransaction, getNmiReturnTransactions } from './lib/nmi.mjs';
import { chargebackOccurredAt, getAllChargebacks } from './lib/zen-dashboard.mjs';

const root=dirname(fileURLToPath(import.meta.url)),port=Number(process.env.PORT||4173),now=()=>new Date().toISOString();
let refundSyncAt=0,refundSyncPromise,refundSyncStatus={ok:null,message:'Not checked'};
let nmiRefundSyncAt=0,nmiRefundSyncPromise,nmiRefundSyncStatus={ok:null,message:'Not checked'};
let chargebackSyncAt=0,chargebackSyncPromise,chargebackSyncStatus={ok:null,message:'Not checked'};
let onboardingScheduleCache={url:'',expiresAt:0};
async function onboardingScheduleUrl(){
  const fallback=process.env.CAL_ONBOARDING_URL||'https://cal.com/moneylabs/30min';
  if(onboardingScheduleCache.expiresAt>Date.now())return onboardingScheduleCache.url;
  if(!process.env.CAL_API_KEY)return fallback;
  try{
    const headers={authorization:`Bearer ${process.env.CAL_API_KEY}`,'cal-api-version':'2024-06-14'};
    const [meResponse,eventResponse]=await Promise.all([fetch('https://api.cal.com/v2/me',{headers}),fetch('https://api.cal.com/v2/event-types',{headers})]);
    if(!meResponse.ok||!eventResponse.ok)throw Error('Cal.com schedule lookup failed');
    const user=(await meResponse.json()).data,events=(await eventResponse.json()).data||[];
    const event=events.find(item=>/on\s*boarding|account creation/i.test(item.title||''))||events.find(item=>item.slug==='30min');
    const schedule=user?.username&&event?.slug?`https://cal.com/${user.username}/${event.slug}`:fallback;
    onboardingScheduleCache={url:schedule,expiresAt:Date.now()+900000};
    return schedule;
  }catch(error){
    console.error('Cal.com schedule lookup failed',error.message);
    return fallback;
  }
}
async function syncAuthorizeRefunds(){
  if(Date.now()-refundSyncAt<300000)return;
  if(refundSyncPromise)return refundSyncPromise;
  refundSyncPromise=(async()=>{let imported=0;const [state,firstOrder]=await Promise.all([one(`SELECT * FROM sync_state WHERE sync_key='authorize_refunds'`),one(`SELECT MIN(created_at) first_at FROM orders WHERE status='paid'`)]);if(!firstOrder?.first_at){refundSyncAt=Date.now();refundSyncStatus={ok:true,message:'No paid orders to reconcile',checkedAt:now()};return}const end=new Date(),first=new Date(firstOrder.first_at),checkpoint=state?.last_success_at?new Date(new Date(state.last_success_at).getTime()-3*86400000):new Date(first.getTime()-86400000);for(let windowStart=new Date(checkpoint);windowStart<end;){const windowEnd=new Date(Math.min(end.getTime(),windowStart.getTime()+30*86400000));for(const refund of await getRecentRefundTransactions(windowStart,windowEnd)){const order=await one(`SELECT * FROM orders WHERE transaction_id=$1`,[refund.action==='void'?refund.transactionId:refund.refTransactionId]);if(!order)continue;const amount=refund.action==='void'?Number(order.amount):Math.abs(Number(refund.amount||0));if(!amount)continue;const stamp=refund.submittedAt||now(),gatewayId=refund.transactionId,inserted=(await run(`INSERT INTO refunds(order_id,lead_id,action,amount,status,original_transaction_id,gateway_transaction_id,response_message,created_at,updated_at) VALUES($1,$2,$3,$4,'succeeded',$5,$6,'Synchronized from Authorize.Net',$7,$7) ON CONFLICT(gateway_transaction_id) DO NOTHING RETURNING id`,[order.id,order.lead_id,refund.action||'refund',amount,order.transaction_id,gatewayId,stamp]))[0];if(!inserted)continue;await run(`UPDATE orders SET refunded_amount=LEAST(amount,refunded_amount+$1),refund_status=CASE WHEN refunded_amount+$1>=amount THEN 'refunded' ELSE 'partially_refunded' END,refund_updated_at=$2 WHERE id=$3`,[amount,stamp,order.id]);await addEvent(order.lead_id,'refund',{value:amount,currency:order.currency,product_id:order.product_id,transaction_id:gatewayId,metadata:{gateway:'authorize_net',action:refund.action||'refund',synchronized:true,original_transaction_id:order.transaction_id}});imported++}windowStart=new Date(windowEnd.getTime()+1000)}const checkedAt=now();await run(`INSERT INTO sync_state(sync_key,last_success_at,status,details,updated_at) VALUES('authorize_refunds',$1,'ok',$2,$1) ON CONFLICT(sync_key) DO UPDATE SET last_success_at=excluded.last_success_at,status=excluded.status,details=excluded.details,updated_at=excluded.updated_at`,[checkedAt,`${imported} new returns imported`]);refundSyncAt=Date.now();refundSyncStatus={ok:true,message:`Full Authorize.Net history synchronized; ${imported} new returns imported`,checkedAt}})().catch(async error=>{refundSyncStatus={ok:false,message:error.message,checkedAt:now()};try{await run(`INSERT INTO sync_state(sync_key,status,details,updated_at) VALUES('authorize_refunds','error',$1,$2) ON CONFLICT(sync_key) DO UPDATE SET status=excluded.status,details=excluded.details,updated_at=excluded.updated_at`,[error.message,now()])}catch{}console.error('Authorize.Net refund sync failed',error.message)}).finally(()=>{refundSyncPromise=null});
  return refundSyncPromise;
}
async function syncNmiRefunds(){
  if(!process.env.NMI_PRIVATE_KEY||Date.now()-nmiRefundSyncAt<300000)return;
  if(nmiRefundSyncPromise)return nmiRefundSyncPromise;
  nmiRefundSyncPromise=(async()=>{
    let imported=0;
    const [state,first]=await Promise.all([one(`SELECT * FROM sync_state WHERE sync_key='nmi_refunds'`),one(`SELECT MIN(created_at) first_at FROM orders WHERE status='paid' AND gateway='nmi'`)]);
    if(!first?.first_at){nmiRefundSyncAt=Date.now();nmiRefundSyncStatus={ok:true,message:'No NMI orders to reconcile',checkedAt:now()};return}
    const start=state?.last_success_at?new Date(new Date(state.last_success_at).getTime()-3*86400000):new Date(new Date(first.first_at).getTime()-86400000),returns=await getNmiReturnTransactions(start,new Date()),[orders,stored]=await Promise.all([many(`SELECT * FROM orders WHERE status='paid' AND gateway='nmi' AND transaction_id IS NOT NULL`),many(`SELECT gateway_transaction_id FROM refunds WHERE gateway_transaction_id IS NOT NULL`)]),orderByTransaction=new Map(orders.map(order=>[String(order.transaction_id),order])),storedIds=new Set(stored.map(item=>String(item.gateway_transaction_id)));
    for(const refund of returns){
      if(storedIds.has(refund.transactionId))continue;
      const order=orderByTransaction.get(refund.originalTransactionId);if(!order||!refund.amount)continue;
      const inserted=(await run(`INSERT INTO refunds(order_id,lead_id,action,amount,status,original_transaction_id,gateway_transaction_id,response_message,created_at,updated_at) VALUES($1,$2,$3,$4,'succeeded',$5,$6,'Synchronized from NMI',$7,$7) ON CONFLICT(gateway_transaction_id) DO NOTHING RETURNING id`,[order.id,order.lead_id,refund.action,refund.amount,order.transaction_id,refund.transactionId,refund.submittedAt]))[0];if(!inserted)continue;
      await run(`UPDATE orders SET refunded_amount=LEAST(amount,refunded_amount+$1),refund_status=CASE WHEN refunded_amount+$1>=amount THEN 'refunded' ELSE 'partially_refunded' END,refund_updated_at=$2 WHERE id=$3`,[refund.amount,refund.submittedAt,order.id]);
      await addEvent(order.lead_id,'refund',{value:refund.amount,currency:order.currency,product_id:order.product_id,transaction_id:refund.transactionId,metadata:{gateway:'nmi',action:refund.action,synchronized:true,original_transaction_id:order.transaction_id}});imported++;
    }
    const checkedAt=now(),message=`NMI history synchronized; ${imported} new returns imported`;
    await run(`INSERT INTO sync_state(sync_key,last_success_at,status,details,updated_at) VALUES('nmi_refunds',$1,'ok',$2,$1) ON CONFLICT(sync_key) DO UPDATE SET last_success_at=excluded.last_success_at,status=excluded.status,details=excluded.details,updated_at=excluded.updated_at`,[checkedAt,message]);nmiRefundSyncAt=Date.now();nmiRefundSyncStatus={ok:true,message,checkedAt};
  })().catch(error=>{nmiRefundSyncStatus={ok:false,message:error.message,checkedAt:now()};console.error('NMI refund sync failed',error.message)}).finally(()=>{nmiRefundSyncPromise=null});
  return nmiRefundSyncPromise;
}
async function syncZenChargebacks(){
  if(!process.env.ZEN_ACCESS_TOKEN)return;
  if(Date.now()-chargebackSyncAt<300000)return;
  if(chargebackSyncPromise)return chargebackSyncPromise;
  chargebackSyncPromise=(async()=>{
    const records=await getAllChargebacks();let imported=0,updated=0,matched=0;
    for(const record of records){
      if(process.env.ZEN_DBA_ID&&String(record.dba?.id)!==String(process.env.ZEN_DBA_ID))continue;
      const caseId=String(record.id),amount=Math.abs(Number(record.amount||0));if(!caseId||!amount)continue;
      const reference=String(record.merchantRefId||''),transactionId=String(record.transaction?.id||''),orderId=/^WC-(\d+)$/i.exec(reference)?.[1],transactionDate=record.transaction?.date;
      let order=transactionId?await one('SELECT * FROM orders WHERE transaction_id=$1',[transactionId]):null;
      // WC invoice ids can overlap with other isolated offers. Require the
      // invoice id, amount, and transaction date to agree before importing.
      if(!order&&orderId&&transactionDate)order=await one(`SELECT * FROM orders WHERE id=$1 AND amount=$2 AND updated_at BETWEEN $3::timestamptz-INTERVAL '2 days' AND $3::timestamptz+INTERVAL '2 days'`,[orderId,amount,transactionDate]);
      if(!order)continue;
      const status=String(record.status||'processed').toLowerCase(),occurred=chargebackOccurredAt(record);
      const existing=await one('SELECT id FROM chargebacks WHERE processor_case_id=$1',[caseId]);
      await run(`INSERT INTO chargebacks(order_id,lead_id,amount,status,processor_case_id,transaction_id,reason,occurred_at,processor_type,attention,fraud,updated_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
        ON CONFLICT(processor_case_id) DO UPDATE SET order_id=COALESCE(excluded.order_id,chargebacks.order_id),lead_id=COALESCE(excluded.lead_id,chargebacks.lead_id),amount=excluded.amount,status=excluded.status,transaction_id=excluded.transaction_id,reason=excluded.reason,occurred_at=excluded.occurred_at,processor_type=excluded.processor_type,attention=excluded.attention,fraud=excluded.fraud,updated_at=excluded.updated_at`,
        [order.id,order.lead_id,amount,status,caseId,String(record.transaction?.id||record.acquirerReferenceNumber||''),String(record.reason?.description||record.description||''),occurred,String(record.type||'Chargeback').toLowerCase(),String(record.attention||'').toLowerCase()==='yes',String(record.fraud||'').toLowerCase()==='yes',now()]);
      if(order)matched++;if(existing)updated++;else imported++;
    }
    const checkedAt=now(),message=`Zen synchronized: ${records.length} chargebacks; ${imported} imported, ${updated} updated, ${matched} matched to orders`;
    await run(`INSERT INTO sync_state(sync_key,last_success_at,status,details,updated_at) VALUES('zen_chargebacks',$1,'ok',$2,$1) ON CONFLICT(sync_key) DO UPDATE SET last_success_at=excluded.last_success_at,status=excluded.status,details=excluded.details,updated_at=excluded.updated_at`,[checkedAt,message]);
    chargebackSyncAt=Date.now();chargebackSyncStatus={ok:true,message,checkedAt};
  })().catch(async error=>{chargebackSyncStatus={ok:false,message:error.message,checkedAt:now()};try{await run(`INSERT INTO sync_state(sync_key,status,details,updated_at) VALUES('zen_chargebacks','error',$1,$2) ON CONFLICT(sync_key) DO UPDATE SET status=excluded.status,details=excluded.details,updated_at=excluded.updated_at`,[error.message,now()])}catch{}console.error('Zen chargeback sync failed',error.message)}).finally(()=>{chargebackSyncPromise=null});
  return chargebackSyncPromise;
}
const types={'.html':'text/html; charset=utf-8','.css':'text/css; charset=utf-8','.js':'text/javascript; charset=utf-8','.json':'application/json; charset=utf-8','.png':'image/png','.jpg':'image/jpeg','.svg':'image/svg+xml'};
const json=(res,status,value)=>{res.writeHead(status,{'content-type':'application/json; charset=utf-8','cache-control':'no-store'});res.end(JSON.stringify(value));};
const csvCell=value=>{let text=value==null?'':String(value);if(/^[=+\-@]/.test(text))text=`'${text}`;return `"${text.replace(/"/g,'""')}"`};
const MAX_REPORTED_ORDER_AMOUNT=1500;
const soldLeadSelect=`SELECT l.id,l.first_name,l.last_name,l.email,l.phone,COUNT(o.id)::int purchase_count,COUNT(o.id) FILTER(WHERE o.transaction_id IS NOT NULL AND o.amount>o.refunded_amount)::int refundable_count,COALESCE(SUM(GREATEST(0,o.amount-o.refunded_amount)) FILTER(WHERE o.transaction_id IS NOT NULL),0) refundable_amount,COALESCE(SUM(o.amount),0) gross_sales,STRING_AGG(o.product_name, ', ' ORDER BY o.created_at) products,MIN(o.created_at) first_purchase_at,MAX(o.updated_at) last_purchase_at,COALESCE(r.refund_count,0)::int refund_count,COALESCE(r.refund_amount,0) refund_amount,COALESCE(SUM(o.amount),0)-COALESCE(r.refund_amount,0) net_sales FROM leads l JOIN orders o ON o.lead_id=l.id AND o.status='paid' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT} LEFT JOIN (SELECT x.lead_id,COUNT(*) refund_count,COALESCE(SUM(x.amount),0) refund_amount FROM refunds x JOIN orders ro ON ro.id=x.order_id WHERE x.status='succeeded' AND ro.amount<=${MAX_REPORTED_ORDER_AMOUNT} GROUP BY x.lead_id) r ON r.lead_id=l.id GROUP BY l.id,l.first_name,l.last_name,l.email,l.phone,r.refund_count,r.refund_amount`;
const reportRange=url=>{const endInput=new Date(url.searchParams.get('end')||Date.now()),end=Number.isNaN(endInput.valueOf())?new Date():endInput,startInput=new Date(url.searchParams.get('start')||new Date(end.getFullYear(),end.getMonth(),1)),start=Number.isNaN(startInput.valueOf())?new Date(end.getFullYear(),end.getMonth(),1):startInput;return {start:start.toISOString(),end:end.toISOString()}};
const num=value=>Number(value||0);
async function campaignReport(url){
  const range=reportRange(url),args=[range.start,range.end],session=`COALESCE(NULLIF(metadata->>'session_id',''),'legacy-'||id::text)`;
  const [eventTotals,leadTotals,orderTotals,refundTotals,chargebackTotals,spendTotals,routes,devices,payments,offers,attribution,viewTrend,leadTrend,revenueTrend]=await Promise.all([
    one(`SELECT COUNT(*) FILTER(WHERE type='page_view') views,COUNT(DISTINCT ${session}) FILTER(WHERE type='page_view') visitors,COUNT(DISTINCT ${session}) FILTER(WHERE type='page_view' AND page='/checkout') checkout_visitors,COUNT(DISTINCT ${session}) FILTER(WHERE type='page_view' AND page='/thankyou') thankyou_visitors,COUNT(*) FILTER(WHERE type='step2_webinar_click') step2_webinar_clicks,COUNT(DISTINCT ${session}) FILTER(WHERE type='step2_webinar_click') step2_webinar_clickers,COUNT(DISTINCT ${session}) FILTER(WHERE type='checkout_start') checkout_started,COUNT(DISTINCT ${session}) FILTER(WHERE type IN('video_unmute','video_25','video_50','video_75','video_100')) video_engaged,COUNT(DISTINCT ${session}) FILTER(WHERE type='video_25') video_25,COUNT(DISTINCT ${session}) FILTER(WHERE type='video_50') video_50,COUNT(DISTINCT ${session}) FILTER(WHERE type='video_75') video_75,COUNT(DISTINCT ${session}) FILTER(WHERE type='video_100') video_100 FROM events WHERE created_at >= $1 AND created_at < $2`,args),
    one(`SELECT COUNT(*) leads FROM leads WHERE created_at >= $1 AND created_at < $2`,args),
    one(`SELECT COUNT(*) attempts,COUNT(*) FILTER(WHERE status='paid') approvals,COUNT(*) FILTER(WHERE status='declined') declines,COUNT(*) FILTER(WHERE status='error') errors,COUNT(DISTINCT lead_id) payment_people,COUNT(DISTINCT lead_id) FILTER(WHERE status='paid') buyers,COUNT(DISTINCT lead_id) FILTER(WHERE status='declined') declined_people,COALESCE(SUM(amount) FILTER(WHERE status='paid'),0) revenue FROM orders WHERE amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2`,args),
    one(`SELECT COUNT(*) refunds_count,COALESCE(SUM(r.amount),0) refunds FROM refunds r JOIN orders o ON o.id=r.order_id WHERE r.status='succeeded' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT} AND r.created_at >= $1 AND r.created_at < $2`,args),
    one(`SELECT (SELECT COUNT(*) FROM chargebacks c LEFT JOIN orders o ON o.id=c.order_id WHERE c.status NOT IN ('won','reversed') AND (o.id IS NULL OR o.amount<=${MAX_REPORTED_ORDER_AMOUNT}) AND c.occurred_at >= $1 AND c.occurred_at < $2) chargebacks_count,(SELECT COUNT(*) FROM orders WHERE status='paid' AND amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2) chargeback_sales_count`,args),
    one(`SELECT COALESCE(SUM(amount),0) traffic_spend,COALESCE(SUM(clicks),0) ad_clicks,COALESCE(SUM(impressions),0) ad_impressions FROM traffic_spend WHERE spend_date >= ($1::timestamptz AT TIME ZONE 'America/Chicago')::date AND spend_date < CASE WHEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::time=time '00:00' THEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::date ELSE ($2::timestamptz AT TIME ZONE 'America/Chicago')::date+1 END`,args),
    many(`SELECT COALESCE(NULLIF(page,''),'/') path,COUNT(DISTINCT ${session})::int visitors,COUNT(*)::int views FROM events WHERE type='page_view' AND created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY views DESC LIMIT 30`,args),
    many(`SELECT COALESCE(NULLIF(metadata->>'device',''),'Unknown') device,COUNT(DISTINCT ${session})::int visitors FROM events WHERE type='page_view' AND created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY visitors DESC`,args),
    many(`SELECT gateway,COALESCE(NULLIF(response_code,''),'—') response_code,COALESCE(NULLIF(response_message,''),'No gateway message') response,status,COUNT(*)::int attempts,COUNT(DISTINCT lead_id)::int people,COALESCE(SUM(amount),0) amount FROM orders WHERE amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2 GROUP BY 1,2,3,4 ORDER BY attempts DESC`,args),
    many(`SELECT product_id offer_key,product_name,COUNT(DISTINCT lead_id)::int people,COUNT(*)::int attempts,COUNT(*) FILTER(WHERE status='paid')::int approvals,COUNT(*) FILTER(WHERE status='declined')::int declines,COALESCE(SUM(amount) FILTER(WHERE status='paid'),0) revenue FROM orders WHERE amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2 GROUP BY product_id,product_name ORDER BY revenue DESC,attempts DESC`,args),
    many(`SELECT COALESCE(NULLIF(l.utm_source,''),NULLIF(l.source,''),'direct') source,COALESCE(NULLIF(l.utm_campaign,''),'—') campaign,COUNT(*)::int leads,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=l.id AND o.status='paid' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT}))::int buyers FROM leads l WHERE l.created_at >= $1 AND l.created_at < $2 GROUP BY 1,2 ORDER BY leads DESC`,args),
    many(`SELECT date_trunc('hour',created_at) bucket,COUNT(*)::int views FROM events WHERE type='page_view' AND created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY 1`,args),
    many(`SELECT date_trunc('hour',created_at) bucket,COUNT(*)::int leads FROM leads WHERE created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY 1`,args),
    many(`SELECT date_trunc('hour',updated_at) bucket,COALESCE(SUM(amount),0) revenue FROM orders WHERE status='paid' AND amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2 GROUP BY 1 ORDER BY 1`,args)
  ]);
  const s={views:num(eventTotals.views),visitors:num(eventTotals.visitors),checkout_visitors:num(eventTotals.checkout_visitors),thankyou_visitors:num(eventTotals.thankyou_visitors),step2_webinar_clicks:num(eventTotals.step2_webinar_clicks),step2_webinar_clickers:num(eventTotals.step2_webinar_clickers),checkout_started:num(eventTotals.checkout_started),video_engaged:num(eventTotals.video_engaged),video_25:num(eventTotals.video_25),video_50:num(eventTotals.video_50),video_75:num(eventTotals.video_75),video_100:num(eventTotals.video_100),leads:num(leadTotals.leads),attempts:num(orderTotals.attempts),approvals:num(orderTotals.approvals),declines:num(orderTotals.declines),declined_attempts:num(orderTotals.declines),errors:num(orderTotals.errors),payment_people:num(orderTotals.payment_people),buyers:num(orderTotals.buyers),declined_people:num(orderTotals.declined_people),revenue:num(orderTotals.revenue),refunds:num(refundTotals.refunds),chargebacks_count:num(chargebackTotals.chargebacks_count),chargeback_sales_count:num(chargebackTotals.chargeback_sales_count),traffic_spend:num(spendTotals.traffic_spend),ad_clicks:num(spendTotals.ad_clicks),ad_impressions:num(spendTotals.ad_impressions)};
  s.net_revenue=s.revenue-s.refunds;s.approval_rate=s.attempts?Number((s.approvals/s.attempts*100).toFixed(1)):0;s.conversion=s.visitors?Number((s.buyers/s.visitors*100).toFixed(2)):0;s.lead_conversion=s.leads?Number((s.buyers/s.leads*100).toFixed(2)):0;s.aov=s.buyers?s.revenue/s.buyers:0;s.rpv=s.visitors?s.revenue/s.visitors:0;s.rpl=s.leads?s.revenue/s.leads:0;
  const trendMap=new Map();for(const rows of [viewTrend,leadTrend,revenueTrend])for(const row of rows){const key=new Date(row.bucket).toISOString(),item=trendMap.get(key)||{bucket:key,views:0,leads:0,revenue:0};item.views+=num(row.views);item.leads+=num(row.leads);item.revenue+=num(row.revenue);trendMap.set(key,item)}
  return {range,summary:s,routes,devices,payments,offers,attribution,trend:[...trendMap.values()].sort((a,b)=>a.bucket.localeCompare(b.bucket))};
}
const secureEqual=(a,b)=>{const x=Buffer.from(String(a||'')),y=Buffer.from(String(b||''));return x.length===y.length&&timingSafeEqual(x,y)};
const adminToken=()=>createHmac('sha256',process.env.SESSION_SECRET||'getqlabs-admin').update('admin-pin-session').digest('base64url');
const adminOk=req=>{const cookie=(req.headers.cookie||'').split(';').map(v=>v.trim()).find(v=>v.startsWith('ql_admin='));return Boolean(cookie)&&secureEqual(decodeURIComponent(cookie.slice(9)),adminToken())};
const requireAdmin=(req,res)=>{if(adminOk(req))return true;return json(res,401,{error:'Admin PIN required'})};
const setAdminSession=(req,res)=>{const secure=(req.headers['x-forwarded-proto']==='https'||process.env.APP_URL?.startsWith('https://'))?'; Secure':'';res.setHeader('set-cookie',`ql_admin=${encodeURIComponent(adminToken())}; Path=/; HttpOnly; SameSite=Strict; Max-Age=604800${secure}`)};
const leadAccessToken=()=>createHmac('sha256',process.env.SESSION_SECRET||'getqlabs-admin').update('lead-data-pin-session').digest('base64url');
const leadAccessOk=req=>{const cookie=(req.headers.cookie||'').split(';').map(v=>v.trim()).find(v=>v.startsWith('ql_leads='));return Boolean(cookie)&&secureEqual(decodeURIComponent(cookie.slice(9)),leadAccessToken())};
const setLeadAccessSession=(req,res)=>{const secure=(req.headers['x-forwarded-proto']==='https'||process.env.APP_URL?.startsWith('https://'))?'; Secure':'';res.setHeader('set-cookie',`ql_leads=${encodeURIComponent(leadAccessToken())}; Path=/; HttpOnly; SameSite=Strict; Max-Age=3600${secure}`)};
const redactLead=lead=>({id:lead.id,first_name:'Protected',last_name:'',email:'Protected',phone:'Protected',display_status:'locked',source:'Protected',utm_source:'',utm_campaign:'',aid:'',tid:'',landing_page:'Protected',email_consent:false,sms_consent:false,created_at:null});
const sessionSecret=()=>process.env.SESSION_SECRET||'';
const sign=value=>createHmac('sha256',sessionSecret()).update(value).digest('base64url');
const makeSession=leadId=>{const value=Buffer.from(JSON.stringify({leadId:Number(leadId),created:Date.now()})).toString('base64url');return `${value}.${sign(value)}`};
const readSession=req=>{try{const cookie=(req.headers.cookie||'').split(';').map(v=>v.trim()).find(v=>v.startsWith('ql_session='));if(!cookie||!sessionSecret())return null;const token=decodeURIComponent(cookie.slice(11)),[value,signature]=token.split('.');if(!secureEqual(signature,sign(value)))return null;const session=JSON.parse(Buffer.from(value,'base64url').toString());return Date.now()-session.created<86400000?session:null}catch{return null}};
const setSession=(req,res,leadId)=>{const secure=(req.headers['x-forwarded-proto']==='https'||process.env.APP_URL?.startsWith('https://'))?'; Secure':'';res.setHeader('set-cookie',`ql_session=${encodeURIComponent(makeSession(leadId))}; Path=/; HttpOnly; SameSite=Lax; Max-Age=86400${secure}`)};
const hashPassword=password=>{const salt=randomBytes(16).toString('hex');return `${salt}:${scryptSync(String(password),salt,64).toString('hex')}`};
const validPassword=(password,stored)=>{try{const[salt,hash]=stored.split(':'),actual=scryptSync(String(password),salt,64);return timingSafeEqual(actual,Buffer.from(hash,'hex'))}catch{return false}};
const makeMemberSession=(id,activityId)=>{const value=Buffer.from(JSON.stringify({id:Number(id),activityId:Number(activityId),created:Date.now()})).toString('base64url');return `${value}.${sign(`member:${value}`)}`};
const readMemberSession=req=>{try{const cookie=(req.headers.cookie||'').split(';').map(v=>v.trim()).find(v=>v.startsWith('ql_member='));if(!cookie||!sessionSecret())return null;const[value,signature]=decodeURIComponent(cookie.slice(10)).split('.');if(!secureEqual(signature,sign(`member:${value}`)))return null;const data=JSON.parse(Buffer.from(value,'base64url').toString());return Date.now()-data.created<2592000000?data:null}catch{return null}};
const setMemberSession=(req,res,id,activityId)=>{const secure=(req.headers['x-forwarded-proto']==='https'||process.env.APP_URL?.startsWith('https://'))?'; Secure':'';res.setHeader('set-cookie',`ql_member=${encodeURIComponent(makeMemberSession(id,activityId))}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000${secure}`)};
const startMemberActivity=async accountId=>(await one('INSERT INTO getqlabs_member_sessions(account_id) VALUES($1) RETURNING id',[accountId])).id;
const touchMemberActivity=async session=>{if(!session?.activityId)return;await run(`UPDATE getqlabs_member_sessions SET duration_seconds=duration_seconds+LEAST(90,GREATEST(0,EXTRACT(EPOCH FROM (NOW()-last_activity_at)))::int),last_activity_at=NOW() WHERE id=$1 AND account_id=$2 AND ended_at IS NULL`,[session.activityId,session.id])};
const endMemberActivity=async session=>{if(!session?.activityId)return;await run(`UPDATE getqlabs_member_sessions SET duration_seconds=duration_seconds+LEAST(90,GREATEST(0,EXTRACT(EPOCH FROM (NOW()-last_activity_at)))::int),last_activity_at=NOW(),ended_at=NOW() WHERE id=$1 AND account_id=$2 AND ended_at IS NULL`,[session.activityId,session.id])};
const memberAccount=async req=>{const session=readMemberSession(req);return session?one('SELECT * FROM getqlabs_member_accounts WHERE id=$1',[session.id]):null};
const entitlements=async account=>{
  if(account?.is_admin)return ['front','oto1','oto2','oto3','oto4','oto5','oto6','oto7'];
  if(!account?.lead_id)return [];
  const rows=await many("SELECT DISTINCT product_id FROM orders WHERE lead_id=$1 AND status='paid'",[account.lead_id]);
  return [...new Set(rows.map(row=>String(row.product_id||'').replace(/_downsell$/,'')).filter(Boolean))];
};

async function body(req){const chunks=[];let size=0;for await(const chunk of req){size+=chunk.length;if(size>1e6)throw Error('Request too large');chunks.push(chunk)}const raw=Buffer.concat(chunks).toString(),type=req.headers['content-type']||'';return type.includes('application/json')?(raw?JSON.parse(raw):{}):Object.fromEntries(new URLSearchParams(raw))}
const clientIp=req=>String(req.headers['x-forwarded-for']||req.socket?.remoteAddress||'').split(',')[0].trim().slice(0,100);
const paymentIpHash=req=>{const ip=clientIp(req);return ip?createHmac('sha256',process.env.SESSION_SECRET||process.env.CRON_SECRET||'qlabs-payment-velocity').update(ip).digest('hex'):''};
const checkoutValidationError=input=>{
  if(String(input.website||'').trim())return 'Payment could not be completed';
  const required=[input.first_name,input.last_name,input.email,input.phone,input.address,input.city,input.state,input.zip];
  if(required.some(value=>!String(value||'').trim()))return 'Complete all contact and billing fields';
  if(!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(input.email)))return 'Enter a valid email address';
  if(String(input.phone).replace(/\D/g,'').length<7)return 'Enter a valid phone number';
  if(String(input.address).trim().length<5||String(input.city).trim().length<2)return 'Enter a valid billing address';
  if(!/^[A-Za-z .'-]{2,30}$/.test(String(input.state).trim()))return 'Enter a valid billing state';
  if(!/^\d{5}(?:-\d{4})?$/.test(String(input.zip).trim()))return 'Enter a valid billing ZIP code';
  return '';
};
async function paymentGuard({leadId,ipHash}){
  const counts=await one(`SELECT
    COUNT(*) FILTER(WHERE $2<>'' AND ip_hash=$2 AND created_at>NOW()-INTERVAL '10 minutes')::int ip_attempts_10m,
    COUNT(*) FILTER(WHERE $2<>'' AND ip_hash=$2 AND status='declined' AND created_at>NOW()-INTERVAL '20 minutes')::int ip_declines_20m,
    COUNT(*) FILTER(WHERE $2<>'' AND ip_hash=$2 AND response_code='253' AND created_at>NOW()-INTERVAL '24 hours')::int ip_fraud_24h,
    COUNT(*) FILTER(WHERE lead_id=$1 AND status='declined' AND created_at>NOW()-INTERVAL '30 minutes')::int lead_declines_30m,
    COUNT(*) FILTER(WHERE lead_id=$1 AND response_code='253' AND created_at>NOW()-INTERVAL '24 hours')::int lead_fraud_24h
    FROM payment_attempts WHERE created_at>NOW()-INTERVAL '24 hours'`,[leadId,ipHash]);
  return Number(counts.lead_fraud_24h)>=1||Number(counts.ip_fraud_24h)>=2||Number(counts.lead_declines_30m)>=3||Number(counts.ip_declines_20m)>=4||Number(counts.ip_attempts_10m)>=8;
}
const startPaymentAttempt=async({leadId,orderId=null,product,ipHash,gateway='nmi'})=>one(`INSERT INTO payment_attempts(lead_id,order_id,gateway,product_id,amount,status,ip_hash) VALUES($1,$2,$3,$4,$5,'started',$6) RETURNING id`,[leadId,orderId,gateway,product.id,product.amount,ipHash]);
const finishPaymentAttempt=(id,status,code='',message='')=>run(`UPDATE payment_attempts SET status=$1,response_code=$2,response_message=$3,updated_at=NOW() WHERE id=$4`,[status,String(code||'').slice(0,40),String(message||'').slice(0,500),id]);
const publicDeclineMessage=(code,message)=>{
  if(String(code)==='202')return 'The card has insufficient funds. Please use a different payment method.';
  if(String(code)==='223')return 'The card is expired. Please use a different payment method.';
  if(String(code)==='225')return 'The security code did not match. Check the CVV and try again.';
  if(String(code)==='264'||/retry in a few days/i.test(String(message)))return 'The issuer asked that this payment be tried again later.';
  return 'The card issuer declined this payment. Please contact the issuer or use a different card.';
};
function stream(file,res,cache='no-cache'){if(!existsSync(file)){res.writeHead(404);return res.end('Not found')}res.writeHead(200,{'content-type':types[extname(file).toLowerCase()]||'application/octet-stream','cache-control':cache});createReadStream(file).pipe(res)}

function syncOfferPricing(pathname,html){
  html=html.replaceAll('wificode@neoai.freshdesk.com','support@kairostechnologylabs.com');
  if(pathname==='/member.html')html=html.replace('</body>','<script src="/assets/member-activity.js"></script></body>');
  if(/^\/thankyou(?:-\d+)?(?:\/|\/index\.html)?$/.test(pathname)){
    const bookingUrl='/api/onboarding/schedule';
    html=html
      .replaceAll('https://wificodemembers.com/auth/sign-up',bookingUrl)
      .replaceAll('https:\\u002F\\u002Fwificodemembers.com\\u002Fauth\\u002Fsign-up','\\u002Fapi\\u002Fonboarding\\u002Fschedule')
      .replaceAll('Click Here To Sign Up','Schedule Your Onboarding Call')
      .replaceAll('Sign Up For Your Account','Schedule Your Onboarding Call')
      .replaceAll('STEP 3:','STEP 2:');
    const style='<style>#row-6akI79Ag53,#heading-4D78-JK5XM,#image-oUaHP-YYRf,#button-6z3ECAhIQI,#heading-OH-br3GG9n,#image-Nhuus-AYlT,#button-IeaVABsPRw{display:none!important}.wc-call-now{position:relative;z-index:99999;background:linear-gradient(135deg,#050a54,#0b4db8);color:#fff;text-align:center;padding:42px 18px;border-bottom:8px solid #ffd43b;box-shadow:0 10px 35px #0005}.wc-call-now>div{max-width:1050px;margin:auto}.wc-call-now h1{margin:0;font:900 clamp(48px,8vw,92px)/1 Arial,sans-serif}.wc-call-now .thanks{margin:10px 0 30px;font:700 clamp(20px,3vw,30px)/1.3 Georgia,serif}.wc-call-now strong{display:inline-block;background:#ffd43b;color:#111827;padding:8px 16px;border-radius:999px;font:800 15px/1.2 Arial,sans-serif;letter-spacing:.08em}.wc-call-now h2{margin:22px 0 8px;font:900 clamp(30px,5vw,58px)/1.05 Arial,sans-serif;text-transform:uppercase}.wc-call-now a{display:inline-block;margin:10px 0;padding:18px 30px;border-radius:14px;color:#fff!important;text-decoration:none;font:900 clamp(28px,5vw,60px)/1 Arial,sans-serif}.wc-call-now .phone{background:#22c55e;box-shadow:0 8px 0 #147a38,0 14px 30px #0005}.wc-call-now .or{margin:28px auto 12px;font:900 25px/1 Arial,sans-serif}.wc-call-now .schedule{background:#7c3aed;box-shadow:0 8px 0 #4c1d95,0 14px 30px #0005}.wc-call-now .refund-notice{box-sizing:border-box;display:block;margin:30px auto 0;max-width:100%;padding:16px 20px;border:3px solid #ffd43b;border-radius:12px;background:#fff;color:#081b61;font:900 clamp(9px,1.6vw,20px)/1.2 Arial,sans-serif;letter-spacing:.02em;white-space:nowrap}.wc-call-now p{margin:22px 0 0;font:700 20px/1.4 Arial,sans-serif}@media(max-width:600px){.wc-call-now{padding:28px 12px}.wc-call-now a{padding:16px 14px;width:100%}.wc-call-now .refund-notice{padding:12px 6px}}</style>';
    const emailFix='<script>(function(){var oldEmail="wificode@neoai.freshdesk.com",newEmail="support@kairostechnologylabs.com";function scrub(root){if(!root)return;if(root.nodeType===3){if(root.nodeValue&&root.nodeValue.includes(oldEmail))root.nodeValue=root.nodeValue.replaceAll(oldEmail,newEmail);return}if(root.nodeType!==1&&root.nodeType!==9&&root.nodeType!==11)return;if(root.nodeType===1){for(var attr of ["href","content"]){var value=root.getAttribute(attr);if(value&&value.includes(oldEmail))root.setAttribute(attr,value.replaceAll(oldEmail,newEmail))}}var walker=document.createTreeWalker(root,NodeFilter.SHOW_TEXT);while(walker.nextNode()){var text=walker.currentNode;if(text.nodeValue&&text.nodeValue.includes(oldEmail))text.nodeValue=text.nodeValue.replaceAll(oldEmail,newEmail)}if(root.querySelectorAll)root.querySelectorAll("[href*=neoai],[content*=neoai]").forEach(function(el){for(var attr of ["href","content"]){var value=el.getAttribute(attr);if(value&&value.includes(oldEmail))el.setAttribute(attr,value.replaceAll(oldEmail,newEmail))}})}new MutationObserver(function(records){records.forEach(function(record){record.addedNodes.forEach(scrub);if(record.type==="characterData")scrub(record.target)})}).observe(document.documentElement,{subtree:true,childList:true,characterData:true});document.addEventListener("DOMContentLoaded",function(){scrub(document.body)});scrub(document.documentElement)})();</script>';
    const callout=emailFix+'<section class="wc-call-now"><div><h1>Congratulations</h1><p class="thanks">Thanks for purchasing MoneyLabs</p><strong>YOUR ORDER IS COMPLETE</strong><h2>Step 1: Call Our Office Now To Get Started</h2><a class="phone" href="tel:+18085006015">(808) 500-6015</a><p>Tap the number or call now so our team can help you get started.</p><div class="or">— OR —</div><a class="schedule" href="'+bookingUrl+'" target="_blank" rel="noreferrer noopener">Schedule Your Onboarding Call</a><div class="refund-notice">FOR REFUNDS PLEASE EMAIL SUPPORT@KAIROSTECHNOLOGYLABS.COM</div></div></section>';
    return html.replace('</head>',`${style}</head>`).replace(/<body([^>]*)>/i,`<body$1>${callout}`);
  }
  return html;
}

async function api(req,res,url){
  if(req.method==='GET'&&url.pathname==='/api/email/open'){
    const id=Number(url.searchParams.get('id')),message=Number.isSafeInteger(id)&&id>0?await one('SELECT id,recipient FROM messages WHERE id=$1',[id]):null;
    const expected=message?createHmac('sha256',process.env.SESSION_SECRET||process.env.CRON_SECRET).update(`${message.id}:${String(message.recipient).toLowerCase()}`).digest('base64url'):'';
    if(message&&secureEqual(String(url.searchParams.get('token')||''),expected))await run('UPDATE messages SET first_opened_at=COALESCE(first_opened_at,NOW()),last_opened_at=NOW(),open_count=open_count+1 WHERE id=$1',[message.id]);
    const pixel=Buffer.from('R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==','base64');res.writeHead(200,{'content-type':'image/gif','content-length':pixel.length,'cache-control':'no-store, no-cache, must-revalidate','x-robots-tag':'noindex'});return res.end(pixel);
  }
  if(req.method==='GET'&&url.pathname==='/api/onboarding/schedule'){
    res.writeHead(302,{location:await onboardingScheduleUrl(),'cache-control':'no-store'});
    return res.end();
  }
  if(['GET','POST'].includes(req.method)&&url.pathname==='/api/unsubscribe'){const email=String(url.searchParams.get('email')||'').trim().toLowerCase(),token=String(url.searchParams.get('token')||''),expected=email?createHmac('sha256',process.env.SESSION_SECRET||process.env.CRON_SECRET).update(email).digest('base64url'):'';if(!email||!secureEqual(token,expected))return json(res,400,{error:'Invalid unsubscribe link'});await run('UPDATE leads SET unsubscribed=TRUE,email_consent=FALSE,updated_at=$1 WHERE LOWER(email)=$2',[now(),email]);if(req.method==='POST')return json(res,200,{ok:true});res.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-store'});return res.end('<!doctype html><meta name="viewport" content="width=device-width"><title>Unsubscribed</title><main style="max-width:560px;margin:12vh auto;padding:30px;font:18px Arial;text-align:center"><h1>You are unsubscribed</h1><p>You will no longer receive marketing emails from this offer.</p></main>')}
  if(req.method==='GET'&&url.pathname==='/api/cron/email'){const supplied=req.headers.authorization||'',expected=`Bearer ${process.env.CRON_SECRET||''}`;if(!process.env.CRON_SECRET||!secureEqual(supplied,expected))return json(res,401,{error:'Unauthorized'});return json(res,200,{ok:true,processed:await processDueMessages()})}
  if(req.method==='POST'&&url.pathname==='/api/member/setup'){const input=await body(req),email=String(input.email||'').trim().toLowerCase(),password=String(input.password||'');if(!email||password.length<8)return json(res,400,{error:'Enter your purchase email and a password of at least 8 characters'});const lead=await one("SELECT l.* FROM leads l WHERE LOWER(l.email)=$1 AND EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=l.id AND o.status='paid')",[email]);if(!lead)return json(res,403,{error:'No approved MoneyLabs purchase was found for that email'});if(await one('SELECT id FROM getqlabs_member_accounts WHERE email=$1 OR lead_id=$2',[email,lead.id]))return json(res,409,{error:'An account already exists. Sign in instead.'});const account=await one('INSERT INTO getqlabs_member_accounts(lead_id,email,password_hash,last_login_at) VALUES($1,$2,$3,NOW()) RETURNING *',[lead.id,email,hashPassword(password)]),activityId=await startMemberActivity(account.id);setMemberSession(req,res,account.id,activityId);return json(res,201,{ok:true})}
  if(req.method==='POST'&&url.pathname==='/api/member/login'){const input=await body(req),account=await one('SELECT * FROM getqlabs_member_accounts WHERE email=$1',[String(input.email||'').trim().toLowerCase()]);if(!account||!validPassword(input.password,account.password_hash))return json(res,401,{error:'Incorrect email or password'});const activityId=await startMemberActivity(account.id);await run('UPDATE getqlabs_member_accounts SET last_login_at=NOW(),updated_at=NOW() WHERE id=$1',[account.id]);setMemberSession(req,res,account.id,activityId);return json(res,200,{ok:true})}
  if(req.method==='POST'&&url.pathname==='/api/member/logout'){await endMemberActivity(readMemberSession(req));res.setHeader('set-cookie','ql_member=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0');return json(res,200,{ok:true})}
  if(req.method==='POST'&&url.pathname==='/api/member/activity'){const session=readMemberSession(req);if(!session)return json(res,401,{error:'Sign in required'});await touchMemberActivity(session);return json(res,200,{ok:true})}
  if(url.pathname.startsWith('/api/member/')){const account=await memberAccount(req);if(!account)return json(res,401,{error:'Sign in required'});const access=await entitlements(account);if(req.method==='GET'&&url.pathname==='/api/member/me')return json(res,200,{email:account.email,isAdmin:account.is_admin,entitlements:access});if(req.method==='GET'&&url.pathname==='/api/member/links')return json(res,200,{items:await many('SELECT id,name,url,created_at FROM getqlabs_member_links WHERE account_id=$1 ORDER BY id DESC',[account.id])});if(req.method==='POST'&&url.pathname==='/api/member/links'){const input=await body(req),name=String(input.name||'').trim().slice(0,100),link=String(input.url||'').trim().slice(0,1000);if(!name||!/^https?:\/\//i.test(link))return json(res,400,{error:'Enter a name and valid link'});const item=await one('INSERT INTO getqlabs_member_links(account_id,name,url) VALUES($1,$2,$3) RETURNING id,name,url,created_at',[account.id,name,link]);return json(res,201,{item})}if(req.method==='GET'&&url.pathname==='/api/member/content')return json(res,200,{items:await many('SELECT id,kind,title,body,created_at FROM getqlabs_member_content WHERE account_id=$1 ORDER BY id DESC',[account.id])});if(req.method==='POST'&&url.pathname==='/api/member/content'){const input=await body(req),item=await one('INSERT INTO getqlabs_member_content(account_id,kind,title,body) VALUES($1,$2,$3,$4) RETURNING id,kind,title,body,created_at',[account.id,String(input.kind||'generated').slice(0,40),String(input.title||'Untitled').slice(0,120),String(input.body||'').slice(0,10000)]);return json(res,201,{item})}if(req.method==='POST'&&url.pathname==='/api/member/request'){const input=await body(req),message=String(input.message||'').trim();if(!message)return json(res,400,{error:'Enter a message'});const item=await one('INSERT INTO getqlabs_member_requests(account_id,kind,message) VALUES($1,$2,$3) RETURNING id,status',[account.id,String(input.kind||'support').slice(0,40),message.slice(0,5000)]);return json(res,201,{item})}}
  if(req.method==='GET'&&url.pathname==='/api/checkout/config'){try{const product=getProduct(url.searchParams.get('product')||'front');if(!process.env.NMI_PUBLIC_KEY||!process.env.NMI_PRIVATE_KEY)throw Error('Checkout is not configured');return json(res,200,{gateway:'nmi',publicKey:process.env.NMI_PUBLIC_KEY,environment:process.env.NMI_ENV||'production',product:{id:product.id,name:product.name,formatted:`$${product.amount.toFixed(2)}`}})}catch(error){return json(res,400,{error:error.message})}}
  if(req.method==='POST'&&url.pathname==='/api/checkout'){
    const input=await body(req),validationError=checkoutValidationError(input);
    if(validationError)return json(res,400,{error:validationError});
    if(!input.consent)return json(res,400,{error:'Payment authorization is required'});
    if(!input.paymentToken)return json(res,400,{error:'Secure card token is required'});
    let product;try{product=getProduct(input.product)}catch(error){return json(res,400,{error:error.message})}
    if(product.id!=='front')return json(res,400,{error:'Initial checkout product is invalid'});
    const ip=clientIp(req),ipHash=paymentIpHash(req),result=await upsertLead({...input,ip,source:'checkout',email_consent:false,sms_consent:false}),lead=result.lead;
    let order=await one('SELECT * FROM orders WHERE lead_id=$1 AND product_id=$2',[lead.id,product.id]);
    if(order?.status==='paid'){
      const profile=await one("SELECT id FROM gateway_profiles WHERE lead_id=$1 AND gateway='nmi'",[lead.id]);
      setSession(req,res,lead.id);
      return json(res,200,{ok:true,next:profile?product.next:'/thankyou',orderId:Number(order.id)});
    }
    if(await paymentGuard({leadId:lead.id,ipHash})){
      await run(`INSERT INTO payment_attempts(lead_id,order_id,gateway,product_id,amount,status,response_code,response_message,ip_hash) VALUES($1,$2,'nmi',$3,$4,'blocked','velocity','Payment velocity limit reached',$5)`,[lead.id,order?.id||null,product.id,product.amount,ipHash]);
      return json(res,429,{error:'For your security, payment attempts are temporarily paused. Please wait 30 minutes or contact support.'});
    }
    const stamp=now();
    if(order)await run("UPDATE orders SET status='pending',gateway='nmi',response_message='',updated_at=$1 WHERE id=$2",[stamp,order.id]);
    else order=(await run("INSERT INTO orders(lead_id,product_id,product_name,amount,status,gateway,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'nmi',$6,$6) RETURNING id",[lead.id,product.id,product.name,product.amount,'pending',stamp]))[0];
    const attempt=await startPaymentAttempt({leadId:lead.id,orderId:order.id,product,ipHash,gateway:'nmi'});
    let payment;
    try{
      payment=await chargeToken({product,paymentToken:input.paymentToken,customer:input,invoice:`ML-${order.id}`});
    }catch(error){
      await finishPaymentAttempt(attempt.id,'declined',error.code,error.message);
      await run("UPDATE orders SET status='declined',response_code=$1,response_message=$2,updated_at=$3 WHERE id=$4",[error.code||'',String(error.message).slice(0,500),now(),order.id]);
      return json(res,402,{error:error.message});
    }
    await finishPaymentAttempt(attempt.id,'approved',payment.responseCode,'Approved');
    await run("UPDATE orders SET status='paid',gateway='nmi',transaction_id=$1,response_code=$2,response_message=$3,updated_at=$4 WHERE id=$5",[payment.transactionId,payment.responseCode,payment.responseText||'Approved',now(),order.id]);
    let profileSaved=false;
    try{
      if(payment.customerVaultId&&payment.transactionId){await run(`INSERT INTO gateway_profiles(lead_id,gateway,customer_profile_id,payment_profile_id,created_at,updated_at) VALUES($1,'nmi',$2,$3,$4,$4) ON CONFLICT(lead_id) DO UPDATE SET gateway='nmi',customer_profile_id=excluded.customer_profile_id,payment_profile_id=excluded.payment_profile_id,updated_at=excluded.updated_at`,[lead.id,payment.customerVaultId,payment.transactionId,now()]);profileSaved=true}
      await addEvent(lead.id,'sale',{value:product.amount,currency:'USD',product_id:product.id,transaction_id:payment.transactionId,metadata:{gateway:'nmi'}});await scheduleAutomations(lead,'conversion');await sendPurchaseEmail(lead,payment.transactionId);setSession(req,res,lead.id);
    }catch(error){console.error('Post-payment fulfillment failed',error)}
    setSession(req,res,lead.id);
    return json(res,200,{ok:true,next:profileSaved?product.next:'/thankyou',orderId:Number(order.id)});
  }
  if(req.method==='POST'&&url.pathname==='/api/purchase'){
    const session=readSession(req);if(!session)return json(res,401,{error:'Your secure checkout session expired. Please complete the initial checkout again.'});
    const input=await body(req);let product;try{product=getProduct(input.product)}catch(error){return json(res,400,{error:error.message})}
    if(product.id==='front')return json(res,400,{error:'Invalid upgrade'});
    const lead=await one('SELECT * FROM leads WHERE id=$1',[session.leadId]),profile=await one('SELECT * FROM gateway_profiles WHERE lead_id=$1',[session.leadId]);
    if(!lead||!profile||!['nmi','authorize_net'].includes(profile.gateway))return json(res,409,{error:'Saved payment profile is unavailable. Please contact support.'});
    let order=await one('SELECT * FROM orders WHERE lead_id=$1 AND product_id=$2',[lead.id,product.id]);
    if(order?.status==='paid')return json(res,200,{ok:true,next:product.next,orderId:Number(order.id)});
    const ipHash=paymentIpHash(req);
    if(profile.gateway==='nmi'&&await paymentGuard({leadId:lead.id,ipHash})){
      await run(`INSERT INTO payment_attempts(lead_id,order_id,gateway,product_id,amount,status,response_code,response_message,ip_hash) VALUES($1,$2,'nmi',$3,$4,'blocked','velocity','Payment velocity limit reached',$5)`,[lead.id,order?.id||null,product.id,product.amount,ipHash]);
      return json(res,429,{error:'Additional payment attempts are temporarily paused. Please wait 30 minutes or contact support.'});
    }
    const stamp=now();
    if(order)await run("UPDATE orders SET status='pending',gateway=$1,response_message='',updated_at=$2 WHERE id=$3",[profile.gateway,stamp,order.id]);
    else order=(await run('INSERT INTO orders(lead_id,product_id,product_name,amount,status,gateway,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$7) RETURNING id',[lead.id,product.id,product.name,product.amount,'pending',profile.gateway,stamp]))[0];
    const attempt=profile.gateway==='nmi'?await startPaymentAttempt({leadId:lead.id,orderId:order.id,product,ipHash,gateway:'nmi'}):null;
    try{
      const payment=profile.gateway==='nmi'?await chargeVault({product,customerVaultId:profile.customer_profile_id,initialTransactionId:profile.payment_profile_id,invoice:`QL-${order.id}`}):await chargeProfile({product,customerProfileId:profile.customer_profile_id,paymentProfileId:profile.payment_profile_id,invoice:`QL-${order.id}`});
      if(attempt)await finishPaymentAttempt(attempt.id,'approved',payment.responseCode,payment.responseText||'Approved');
      await run("UPDATE orders SET status='paid',gateway=$1,transaction_id=$2,response_code=$3,response_message=$4,updated_at=$5 WHERE id=$6",[profile.gateway,payment.transactionId,payment.responseCode,payment.responseText||'Approved',now(),order.id]);
      await addEvent(lead.id,'sale',{value:product.amount,currency:'USD',product_id:product.id,transaction_id:payment.transactionId,metadata:{gateway:profile.gateway,one_click:true}});
      return json(res,200,{ok:true,next:product.next,orderId:Number(order.id)});
    }catch(error){
      if(attempt)await finishPaymentAttempt(attempt.id,'declined',error.code,error.message);
      await run("UPDATE orders SET status='declined',response_code=$1,response_message=$2,updated_at=$3 WHERE id=$4",[error.code||'',String(error.message).slice(0,500),now(),order.id]);
      return json(res,402,{error:profile.gateway==='nmi'?publicDeclineMessage(error.code,error.message):error.message});
    }
  }
  if(req.method==='POST'&&url.pathname==='/api/leads'){const input=await body(req);input.ip=req.headers['x-forwarded-for']?.split(',')[0]||req.socket.remoteAddress||'';const result=await upsertLead(input);await addEvent(result.lead.id,'opt_in',{page:input.landing_page,metadata:{source:input.source||'website'}});if(result.created)await scheduleAutomations(result.lead);return json(res,201,{ok:true,id:Number(result.lead.id)})}
  if(req.method==='POST'&&url.pathname==='/api/events'){const input=await body(req),allowed=new Set(['page_view','checkout_click','checkout_start','step2_webinar_click','video_unmute','video_25','video_50','video_75','video_100']);if(!allowed.has(input.type))return json(res,400,{error:'Unsupported event'});await addEvent(null,input.type,{page:input.page,product_id:input.product_id,metadata:{aid:input.aid,tid:input.tid,utm_source:input.utm_source,utm_campaign:input.utm_campaign,session_id:String(input.session_id||'').slice(0,80),device:String(input.device||'').slice(0,20)}});return json(res,201,{ok:true})}
  if(req.method==='POST'&&url.pathname==='/api/admin/login'){const input=await body(req);if(!secureEqual(String(input.pin||''),'127'))return json(res,401,{error:'Incorrect PIN'});setAdminSession(req,res);return json(res,200,{ok:true})}
  if(url.pathname.startsWith('/api/admin/')){
    if(!requireAdmin(req,res))return;
    if(req.method==='POST'&&url.pathname==='/api/admin/email-consent-backfill'){const updated=await run(`UPDATE leads SET email_consent=TRUE,updated_at=NOW() WHERE email IS NOT NULL AND email<>'' AND unsubscribed=FALSE AND email_consent=FALSE RETURNING id`);const totals=await one(`SELECT COUNT(*) FILTER(WHERE email IS NOT NULL AND email<>'' AND email_consent=TRUE AND unsubscribed=FALSE)::int eligible,COUNT(*) FILTER(WHERE unsubscribed=TRUE)::int suppressed FROM leads`);return json(res,200,{ok:true,updated:updated.length,...totals})}
    if(req.method==='GET'&&url.pathname==='/api/admin/email-center'){const [audiences,stats,activity]=await Promise.all([one(`SELECT COUNT(*) FILTER(WHERE email IS NOT NULL AND email<>'' AND email_consent=TRUE AND unsubscribed=FALSE)::int all,COUNT(*) FILTER(WHERE email IS NOT NULL AND email<>'' AND email_consent=TRUE AND unsubscribed=FALSE AND NOT EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=leads.id AND o.status='paid'))::int leads,COUNT(*) FILTER(WHERE email IS NOT NULL AND email<>'' AND email_consent=TRUE AND unsubscribed=FALSE AND EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=leads.id AND o.status='paid'))::int buyers FROM leads`),one(`SELECT COUNT(*) FILTER(WHERE channel IN('email','transactional_email') AND status='scheduled')::int scheduled,COUNT(*) FILTER(WHERE channel IN('email','transactional_email') AND status='sent')::int sent,COUNT(*) FILTER(WHERE channel IN('email','transactional_email') AND status='failed')::int failed,COUNT(*) FILTER(WHERE channel IN('email','transactional_email') AND first_opened_at IS NOT NULL)::int opened FROM messages`),many(`SELECT m.id,m.channel,m.recipient,m.subject,m.status,m.provider_id,m.error,m.sent_at,m.created_at,m.first_opened_at,m.last_opened_at,m.open_count,l.first_name,l.last_name,a.name automation_name FROM messages m JOIN leads l ON l.id=m.lead_id LEFT JOIN automations a ON a.id=m.automation_id WHERE m.channel IN('email','transactional_email') ORDER BY m.created_at DESC LIMIT 200`)]);return json(res,200,{configured:Boolean((process.env.RESEND_API_KEY&&process.env.EMAIL_FROM)||(process.env.EMAIL_RELAY_URL&&process.env.EMAIL_RELAY_SECRET)),audiences,stats,activity})}
    if(req.method==='GET'&&url.pathname==='/api/admin/email-sender'){if(!process.env.EMAIL_RELAY_URL||!process.env.EMAIL_RELAY_SECRET)return json(res,409,{error:'Email relay is not configured'});const response=await fetch(process.env.EMAIL_RELAY_URL,{headers:{authorization:`Bearer ${process.env.EMAIL_RELAY_SECRET}`}}),data=await response.json();return json(res,response.ok?200:response.status,data)}
    if(req.method==='POST'&&url.pathname==='/api/admin/email-send'){const input=await body(req),audience=String(input.audience||'individual'),subject=String(input.subject||'').trim().slice(0,200),message=String(input.message||'').trim().slice(0,20000);if(!process.env.RESEND_API_KEY||!process.env.EMAIL_FROM)return json(res,409,{error:'Email provider is not configured'});if(!subject||!message)return json(res,400,{error:'Subject and message are required'});let extra='',params=[subject,message];if(audience==='individual'){const email=String(input.email||'').trim().toLowerCase();if(!email)return json(res,400,{error:'Recipient email is required'});extra='AND LOWER(email)=$3';params.push(email)}else if(audience==='leads')extra="AND NOT EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=leads.id AND o.status='paid')";else if(audience==='buyers')extra="AND EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=leads.id AND o.status='paid')";else if(audience!=='all')return json(res,400,{error:'Invalid audience'});const rows=await run(`INSERT INTO messages(lead_id,channel,recipient,subject,body,status,scheduled_at,created_at) SELECT id,'email',email,$1,$2,'scheduled',NOW(),NOW() FROM leads WHERE email IS NOT NULL AND email<>'' AND email_consent=TRUE AND unsubscribed=FALSE ${extra} RETURNING id`,params);if(!rows.length)return json(res,409,{error:'No consented, subscribed recipients match this selection'});await processDueMessages();return json(res,201,{ok:true,queued:rows.length})}
    if(req.method==='POST'&&url.pathname==='/api/admin/leads/unlock'){const input=await body(req);if(!secureEqual(String(input.pin||''),'0720'))return json(res,401,{error:'Incorrect lead access PIN'});setLeadAccessSession(req,res);return json(res,200,{ok:true})}
    if(req.method==='GET'&&url.pathname==='/api/admin/report'){void Promise.all([syncAuthorizeRefunds(),syncNmiRefunds(),syncZenChargebacks()]);return json(res,200,await campaignReport(url))}
    if(req.method==='GET'&&url.pathname==='/api/admin/system-audit'){
      const identity=await one(`SELECT current_database() database,current_user db_user`),orderProducts=await many(`SELECT product_id,product_name,MIN(amount) min_amount,MAX(amount) max_amount,COUNT(*)::int records FROM orders GROUP BY 1,2 ORDER BY 1,2`),databaseFingerprint=createHash('sha256').update(process.env.DATABASE_URL||'missing').digest('hex').slice(0,16);
      return json(res,200,{offer:'getqlabs',gateway:'authorize_net',legacyGateway:'nmi',database:{...identity,fingerprint:databaseFingerprint},catalog:products,orderProducts});
    }
    if(req.method==='POST'&&url.pathname==='/api/admin/repair-authorize-profile'){
      const input=await body(req),order=await one("SELECT id,lead_id,transaction_id FROM orders WHERE id=$1 AND status='paid' AND gateway='authorize_net'",[Number(input.order_id)]);
      if(!order?.transaction_id)return json(res,404,{error:'Approved Authorize.Net order not found'});
      const saved=await one('SELECT id FROM gateway_profiles WHERE lead_id=$1',[order.lead_id]);
      if(saved)return json(res,200,{ok:true,repaired:false});
      let repaired=false,profileWarning='';
      try{
        const profile=await createProfileFromTransaction(order.transaction_id);
        if(!profile.customerProfileId||!profile.paymentProfileId)throw Error('Authorize.Net did not return a saved payment profile');
        await run(`INSERT INTO gateway_profiles(lead_id,gateway,customer_profile_id,payment_profile_id,created_at,updated_at) VALUES($1,'authorize_net',$2,$3,NOW(),NOW()) ON CONFLICT(lead_id) DO UPDATE SET gateway='authorize_net',customer_profile_id=excluded.customer_profile_id,payment_profile_id=excluded.payment_profile_id,updated_at=NOW()`,[order.lead_id,profile.customerProfileId,profile.paymentProfileId]);
        repaired=true;
      }catch(error){profileWarning=error.message}
      const lead=await one('SELECT * FROM leads WHERE id=$1',[order.lead_id]);
      const emailSent=await sendPurchaseEmail(lead,order.transaction_id);
      return json(res,200,{ok:true,repaired,emailSent,profileWarning});
    }
    if(req.method==='GET'&&url.pathname==='/api/admin/authorize-profile-diagnostics'){
      const order=await one("SELECT id,lead_id FROM orders WHERE id=$1 AND status='paid' AND gateway='authorize_net'",[Number(url.searchParams.get('order_id'))]);
      if(!order)return json(res,404,{error:'Approved Authorize.Net order not found'});
      const profile=await one("SELECT customer_profile_id,payment_profile_id FROM gateway_profiles WHERE lead_id=$1 AND gateway='authorize_net'",[order.lead_id]);
      if(!profile)return json(res,404,{error:'Authorize.Net payment profile not found'});
      const result=await validateCustomerPaymentProfile(profile.customer_profile_id,profile.payment_profile_id);
      return json(res,200,{ok:true,orderId:Number(order.id),profileValid:result.valid});
    }
    if(req.method==='POST'&&url.pathname==='/api/admin/member-admin'){const input=await body(req),email=String(input.email||'').trim().toLowerCase(),password=String(input.password||'');if(!email||password.length<8)return json(res,400,{error:'Email and password required'});const account=await one(`INSERT INTO getqlabs_member_accounts(email,password_hash,is_admin) VALUES($1,$2,TRUE) ON CONFLICT(email) DO UPDATE SET password_hash=excluded.password_hash,is_admin=TRUE,updated_at=NOW() RETURNING id,email,is_admin`,[email,hashPassword(password)]);return json(res,200,{account})}
    if(req.method==='GET'&&url.pathname==='/api/admin/authorize-diagnostics'){const first=await one(`SELECT MIN(created_at) first_at FROM orders`),start=first?.first_at||new Date(Date.now()-30*86400000),report=await getSettledTransactionDiagnostics(new Date(new Date(start).getTime()-86400000),new Date()),orders=await many(`(SELECT transaction_id FROM orders WHERE transaction_id IS NOT NULL ORDER BY updated_at DESC LIMIT 20) UNION ALL (SELECT transaction_id FROM orders WHERE transaction_id IS NOT NULL ORDER BY updated_at ASC LIMIT 20)`),details=[];for(const order of orders){try{details.push(await getTransactionDetails(order.transaction_id))}catch(error){details.push({transactionId:order.transaction_id,error:error.message})}}const gatewayDates=details.map(item=>item.submittedAt).filter(Boolean).sort();return json(res,200,{...report,gatewayDateRange:{first:gatewayDates[0]||null,last:gatewayDates.at(-1)||null},orderStatusCounts:details.reduce((out,item)=>{const key=item.error?`error: ${item.error}`:`${item.transactionType||'unknown'} / ${item.status||'unknown'} / batch:${item.batchId||'none'}`;out[key]=(out[key]||0)+1;return out},{})})}
    if(req.method==='GET'&&url.pathname==='/api/admin/traffic-spend'){
      // Reconciliation must never delay or blank the live dashboard. Both sync
      // functions handle and persist their own errors while cached DB totals render.
      void Promise.all([syncAuthorizeRefunds(),syncNmiRefunds(),syncZenChargebacks()]);
      const period=reportRange(url),params=[period.start,period.end],[orders,refundTotal,spend,items,refundItems,chargebackItems]=await Promise.all([
        one(`SELECT COALESCE(SUM(amount),0) gross_revenue FROM orders WHERE status='paid' AND amount<=${MAX_REPORTED_ORDER_AMOUNT} AND updated_at >= $1 AND updated_at < $2`,params),
        one(`SELECT COALESCE(SUM(r.amount),0) total FROM refunds r JOIN orders o ON o.id=r.order_id WHERE r.status='succeeded' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT} AND r.created_at >= $1 AND r.created_at < $2`,params),
        one(`SELECT COALESCE(SUM(amount),0) total FROM traffic_spend WHERE spend_date >= ($1::timestamptz AT TIME ZONE 'America/Chicago')::date AND spend_date < CASE WHEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::time=time '00:00' THEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::date ELSE ($2::timestamptz AT TIME ZONE 'America/Chicago')::date+1 END`,params),
        many(`SELECT id,spend_date,amount,clicks,impressions,source,notes,created_at FROM traffic_spend WHERE spend_date >= ($1::timestamptz AT TIME ZONE 'America/Chicago')::date AND spend_date < CASE WHEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::time=time '00:00' THEN ($2::timestamptz AT TIME ZONE 'America/Chicago')::date ELSE ($2::timestamptz AT TIME ZONE 'America/Chicago')::date+1 END ORDER BY spend_date DESC,id DESC`,params),
        many(`SELECT r.id,r.amount,r.action,r.created_at,l.first_name,l.last_name,l.email,o.product_name FROM refunds r JOIN orders o ON o.id=r.order_id JOIN leads l ON l.id=r.lead_id WHERE r.status='succeeded' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT} AND r.created_at >= $1 AND r.created_at < $2 ORDER BY r.created_at DESC,r.id DESC`,params),
        many(`SELECT c.*,l.first_name,l.last_name,l.email,COALESCE(o.product_name,'Manual adjustment') product_name FROM chargebacks c LEFT JOIN orders o ON o.id=c.order_id LEFT JOIN leads l ON l.id=c.lead_id WHERE c.status NOT IN ('won','reversed') AND (o.id IS NULL OR o.amount<=${MAX_REPORTED_ORDER_AMOUNT}) AND c.occurred_at >= $1 AND c.occurred_at < $2 ORDER BY c.occurred_at DESC,c.id DESC`,params)
      ]);
      const grossRevenue=Number(orders?.gross_revenue||0),refunds=Number(refundTotal?.total||0),chargebacks=chargebackItems.reduce((sum,item)=>sum+Number(item.amount||0),0),revenue=grossRevenue-refunds,totalSpend=Number(spend?.total||0);
      return json(res,200,{grossRevenue,refunds,chargebacks,revenue,totalSpend,profit:grossRevenue-refunds-chargebacks-totalSpend,items,refundItems,chargebackItems,refundSyncStatus,nmiRefundSyncStatus,chargebackSyncStatus});
    }
    if(req.method==='POST'&&url.pathname==='/api/admin/traffic-spend'){
      const input=await body(req),spendDate=String(input.spend_date||'').trim(),amount=Math.round(Number(input.amount)*100)/100,clicks=input.clicks===''||input.clicks==null?0:Number(input.clicks),impressions=input.impressions===''||input.impressions==null?0:Number(input.impressions);
      if(!/^\d{4}-\d{2}-\d{2}$/.test(spendDate)||Number.isNaN(Date.parse(`${spendDate}T00:00:00Z`)))return json(res,400,{error:'Choose a valid spend date'});
      if(!Number.isFinite(amount)||amount<=0)return json(res,400,{error:'Enter a traffic spend greater than zero'});
      if(!Number.isSafeInteger(clicks)||clicks<0||!Number.isSafeInteger(impressions)||impressions<0)return json(res,400,{error:'Clicks and impressions must be whole numbers of zero or more'});
      const item=await one(`INSERT INTO traffic_spend(spend_date,amount,clicks,impressions,source,notes) VALUES($1,$2,$3,$4,$5,$6) RETURNING id,spend_date,amount,clicks,impressions,source,notes,created_at`,[spendDate,amount,clicks,impressions,String(input.source||'').trim().slice(0,120),String(input.notes||'').trim().slice(0,500)]);
      return json(res,201,{ok:true,item});
    }
    const trafficSpendMatch=url.pathname.match(/^\/api\/admin\/traffic-spend\/(\d+)$/);
    if(trafficSpendMatch&&req.method==='PUT'){
      const id=Number(trafficSpendMatch[1]),input=await body(req),spendDate=String(input.spend_date||'').trim(),amount=Math.round(Number(input.amount)*100)/100,clicks=input.clicks===''||input.clicks==null?0:Number(input.clicks),impressions=input.impressions===''||input.impressions==null?0:Number(input.impressions);
      if(!Number.isSafeInteger(id)||id<1)return json(res,400,{error:'Invalid traffic spend entry'});
      if(!/^\d{4}-\d{2}-\d{2}$/.test(spendDate)||Number.isNaN(Date.parse(`${spendDate}T00:00:00Z`)))return json(res,400,{error:'Choose a valid spend date'});
      if(!Number.isFinite(amount)||amount<=0)return json(res,400,{error:'Enter a traffic spend greater than zero'});
      if(!Number.isSafeInteger(clicks)||clicks<0||!Number.isSafeInteger(impressions)||impressions<0)return json(res,400,{error:'Clicks and impressions must be whole numbers of zero or more'});
      const item=await one(`UPDATE traffic_spend SET spend_date=$1,amount=$2,clicks=$3,impressions=$4,source=$5,notes=$6 WHERE id=$7 RETURNING id,spend_date,amount,clicks,impressions,source,notes,created_at`,[spendDate,amount,clicks,impressions,String(input.source||'').trim().slice(0,120),String(input.notes||'').trim().slice(0,500),id]);
      if(!item)return json(res,404,{error:'Traffic spend entry not found'});
      return json(res,200,{ok:true,item});
    }
    if(trafficSpendMatch&&req.method==='DELETE'){
      const id=Number(trafficSpendMatch[1]);if(!Number.isSafeInteger(id)||id<1)return json(res,400,{error:'Invalid traffic spend entry'});
      const item=await one('DELETE FROM traffic_spend WHERE id=$1 RETURNING id',[id]);if(!item)return json(res,404,{error:'Traffic spend entry not found'});
      return json(res,200,{ok:true,id});
    }
    if(req.method==='GET'&&url.pathname==='/api/admin/leads/export'&&!leadAccessOk(req))return json(res,403,{error:'Lead access PIN required'});
    if(req.method==='GET'&&url.pathname==='/api/admin/leads/export'){const items=await many("SELECT l.*,CASE WHEN EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=l.id AND o.status='paid') THEN 'customer' ELSE l.status END AS display_status FROM leads l ORDER BY l.created_at DESC"),columns=[['ID','id'],['First Name','first_name'],['Last Name','last_name'],['Email','email'],['Phone','phone'],['Status','display_status'],['Source','source'],['Tags','tags'],['Notes','notes'],['Email Consent','email_consent'],['SMS Consent','sms_consent'],['Unsubscribed','unsubscribed'],['AID','aid'],['TID','tid'],['UTM Source','utm_source'],['UTM Campaign','utm_campaign'],['Landing Page','landing_page'],['Created','created_at'],['Updated','updated_at']],csv='\uFEFF'+[columns.map(([label])=>csvCell(label)).join(','),...items.map(item=>columns.map(([,key])=>csvCell(item[key])).join(','))].join('\r\n');res.writeHead(200,{'content-type':'text/csv; charset=utf-8','content-disposition':`attachment; filename="getqlabs-leads-${now().slice(0,10)}.csv"`,'cache-control':'no-store'});return res.end(csv)}
    if(req.method==='GET'&&url.pathname==='/api/admin/orders'){const q=String(url.searchParams.get('q')||'').trim().slice(0,100),range=reportRange(url),pageSize=50,filter=`o.amount<=${MAX_REPORTED_ORDER_AMOUNT} AND o.updated_at >= $1 AND o.updated_at < $2 AND ($3='' OR CONCAT_WS(' ',l.first_name,l.last_name) ILIKE '%'||$3||'%' OR COALESCE(l.email,'') ILIKE '%'||$3||'%' OR COALESCE(l.phone,'') ILIKE '%'||$3||'%' OR COALESCE(o.product_name,'') ILIKE '%'||$3||'%' OR COALESCE(o.transaction_id,'') ILIKE '%'||$3||'%')`,params=[range.start,range.end,q],total=Number((await one(`SELECT COUNT(*) AS total FROM orders o JOIN leads l ON l.id=o.lead_id WHERE ${filter}`,params)).total),pages=Math.max(1,Math.ceil(total/pageSize)),page=Math.min(pages,Math.max(1,Number(url.searchParams.get('page'))||1)),offset=(page-1)*pageSize,items=await many(`SELECT o.*,l.first_name,l.last_name FROM orders o JOIN leads l ON l.id=o.lead_id WHERE ${filter} ORDER BY o.updated_at DESC LIMIT $4 OFFSET $5`,[...params,pageSize,offset]);return json(res,200,{items,pagination:{page,pageSize,total,pages},range,query:q})}
    if(req.method==='POST'&&url.pathname==='/api/admin/refunds'){
      const input=await body(req);
      if(!secureEqual(String(input.pin||''),'127'))return json(res,401,{error:'Incorrect confirmation PIN'});
      const orderId=Number(input.orderId);
      if(!Number.isSafeInteger(orderId)||orderId<1)return json(res,400,{error:'Invalid order'});
      const current=await one('SELECT * FROM orders WHERE id=$1',[orderId]);
      if(!current||current.status!=='paid'||!current.transaction_id)return json(res,409,{error:'Only approved gateway transactions can be refunded'});
      if(Number(current.amount)>MAX_REPORTED_ORDER_AMOUNT)return json(res,409,{error:'This transaction is outside the MoneyLabs reporting limit'});
      const remaining=Number(current.amount)-Number(current.refunded_amount||0),requested=input.amount==null||input.amount===''?remaining:Number(input.amount),amount=Math.round(requested*100)/100;
      if(!Number.isFinite(amount)||amount<=0)return json(res,400,{error:'Refund amount must be greater than zero'});
      const stamp=now(),reserved=(await run(`UPDATE orders SET refunded_amount=refunded_amount+$1,refund_status='processing',refund_updated_at=$2 WHERE id=$3 AND status='paid' AND refund_status<>'processing' AND amount-refunded_amount >= $1 RETURNING *`,[amount,stamp,orderId]))[0];
      if(!reserved)return json(res,409,{error:'Refund exceeds the remaining refundable amount or another refund is processing'});
      let audit;
      try{
        audit=(await run(`INSERT INTO refunds(order_id,lead_id,amount,status,original_transaction_id,created_at,updated_at) VALUES($1,$2,$3,'processing',$4,$5,$5) RETURNING *`,[orderId,reserved.lead_id,amount,reserved.transaction_id,stamp]))[0];
      }catch(error){
        await run(`UPDATE orders SET refunded_amount=GREATEST(0,refunded_amount-$1),refund_status=CASE WHEN refunded_amount-$1<=0 THEN '' ELSE 'partially_refunded' END,refund_updated_at=$2 WHERE id=$3`,[amount,now(),orderId]);
        throw error;
      }
      let gateway;
      try{
        gateway=reserved.gateway==='nmi'?{...(await refundTransaction({transactionId:reserved.transaction_id,amount})),action:'refund'}:await refundOrVoid({transactionId:reserved.transaction_id,amount,invoice:`QL-R-${audit.id}`});
      }catch(error){
        await run(`UPDATE refunds SET status='failed',response_message=$1,updated_at=$2 WHERE id=$3`,[String(error.message).slice(0,500),now(),audit.id]);
        await run(`UPDATE orders SET refunded_amount=GREATEST(0,refunded_amount-$1),refund_status=CASE WHEN refunded_amount-$1<=0 THEN '' WHEN refunded_amount-$1<amount THEN 'partially_refunded' ELSE 'refunded' END,refund_updated_at=$2 WHERE id=$3`,[amount,now(),orderId]);
        return json(res,409,{error:error.message});
      }
      const finalAmount=gateway.action==='void'?Number(reserved.amount):amount;
      try{
        if(finalAmount>amount)await run('UPDATE orders SET refunded_amount=amount WHERE id=$1',[orderId]);
        await run(`UPDATE refunds SET action=$1,amount=$2,status='succeeded',gateway_transaction_id=$3,response_message=$4,updated_at=$5 WHERE id=$6`,[gateway.action,finalAmount,gateway.transactionId,`${gateway.action==='void'?'Voided':'Refunded'} successfully`,now(),audit.id]);
        await run(`UPDATE orders SET refund_status=CASE WHEN refunded_amount>=amount THEN 'refunded' ELSE 'partially_refunded' END,refund_updated_at=$1 WHERE id=$2`,[now(),orderId]);
        await addEvent(reserved.lead_id,'refund',{value:finalAmount,currency:reserved.currency,product_id:reserved.product_id,transaction_id:gateway.transactionId,metadata:{gateway:reserved.gateway,action:gateway.action,order_id:orderId,original_transaction_id:reserved.transaction_id}});
      }catch(error){
        console.error('Refund succeeded but audit synchronization failed',error);
        return json(res,200,{ok:true,action:gateway.action,amount:finalAmount,transactionId:gateway.transactionId,warning:'The gateway completed the action, but dashboard synchronization requires review.'});
      }
      return json(res,200,{ok:true,action:gateway.action,amount:finalAmount,transactionId:gateway.transactionId});
    }
    if(req.method==='GET'&&url.pathname==='/api/admin/sales/export'){const items=await many(`SELECT * FROM (${soldLeadSelect}) s ORDER BY last_purchase_at DESC`),columns=[['Lead ID','id'],['First Name','first_name'],['Last Name','last_name'],['Email','email'],['Phone','phone'],['Purchase Count','purchase_count'],['Products Purchased','products'],['Gross Sales','gross_sales'],['Refund Count','refund_count'],['Refund Amount','refund_amount'],['Net Sales','net_sales'],['First Purchase','first_purchase_at'],['Last Purchase','last_purchase_at']],csv='\uFEFF'+[columns.map(([label])=>csvCell(label)).join(','),...items.map(item=>columns.map(([,key])=>csvCell(item[key])).join(','))].join('\r\n');res.writeHead(200,{'content-type':'text/csv; charset=utf-8','content-disposition':`attachment; filename="getqlabs-sold-leads-${now().slice(0,10)}.csv"`,'cache-control':'no-store'});return res.end(csv)}
    if(req.method==='GET'&&url.pathname==='/api/admin/buyer-orders'){const leadId=Number(url.searchParams.get('leadId'));if(!Number.isSafeInteger(leadId)||leadId<1)return json(res,400,{error:'Invalid buyer'});const items=await many(`SELECT o.id,o.product_name,o.amount,o.refunded_amount,o.refund_status,o.transaction_id,o.gateway,o.updated_at FROM orders o WHERE o.lead_id=$1 AND o.status='paid' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT} ORDER BY o.updated_at DESC`,[leadId]);return json(res,200,{items})}
    if(req.method==='GET'&&url.pathname==='/api/admin/buyer-member-stats'){const leadId=Number(url.searchParams.get('leadId'));if(!Number.isSafeInteger(leadId)||leadId<1)return json(res,400,{error:'Invalid buyer'});const member=await one(`SELECT m.id,m.email,m.created_at,m.last_login_at,COUNT(s.id)::int login_count,COALESCE(SUM(s.duration_seconds),0)::int total_seconds,MAX(s.last_activity_at) last_activity_at,BOOL_OR(s.ended_at IS NULL AND s.last_activity_at>NOW()-INTERVAL '2 minutes') online FROM getqlabs_member_accounts m LEFT JOIN getqlabs_member_sessions s ON s.account_id=m.id WHERE m.lead_id=$1 GROUP BY m.id`,[leadId]);if(!member)return json(res,200,{created:false});const sessions=await many(`SELECT started_at,last_activity_at,ended_at,duration_seconds FROM getqlabs_member_sessions WHERE account_id=$1 ORDER BY started_at DESC LIMIT 20`,[member.id]);return json(res,200,{created:true,member:{email:member.email,createdAt:member.created_at,lastLoginAt:member.last_login_at,loginCount:Number(member.login_count),totalSeconds:Number(member.total_seconds),lastActivityAt:member.last_activity_at,online:Boolean(member.online)},sessions})}
    if(req.method==='GET'&&url.pathname==='/api/admin/sales'){const q=String(url.searchParams.get('q')||'').trim().slice(0,100),pageSize=50,filter=`($1='' OR CONCAT_WS(' ',s.first_name,s.last_name) ILIKE '%'||$1||'%' OR COALESCE(s.email,'') ILIKE '%'||$1||'%' OR COALESCE(s.phone,'') ILIKE '%'||$1||'%' OR (REGEXP_REPLACE($1,'\\D','','g')<>'' AND REGEXP_REPLACE(COALESCE(s.phone,''),'\\D','','g') LIKE '%'||REGEXP_REPLACE($1,'\\D','','g')||'%'))`,total=Number((await one(`SELECT COUNT(*) AS total FROM (${soldLeadSelect}) s WHERE ${filter}`,[q])).total),pages=Math.max(1,Math.ceil(total/pageSize)),page=Math.min(pages,Math.max(1,Number(url.searchParams.get('page'))||1)),offset=(page-1)*pageSize,items=await many(`SELECT * FROM (${soldLeadSelect}) s WHERE ${filter} ORDER BY last_purchase_at DESC LIMIT $2 OFFSET $3`,[q,pageSize,offset]);return json(res,200,{items,pagination:{page,pageSize,total,pages},query:q})}
    if(req.method==='GET'&&url.pathname==='/api/admin/leads'){const q=String(url.searchParams.get('q')||'').trim().slice(0,100),pageSize=Math.min(100,Math.max(10,Number(url.searchParams.get('pageSize'))||25)),filter=`($1='' OR CONCAT_WS(' ',l.first_name,l.last_name) ILIKE '%'||$1||'%' OR COALESCE(l.email,'') ILIKE '%'||$1||'%' OR COALESCE(l.phone,'') ILIKE '%'||$1||'%' OR (REGEXP_REPLACE($1,'\\D','','g')<>'' AND REGEXP_REPLACE(COALESCE(l.phone,''),'\\D','','g') LIKE '%'||REGEXP_REPLACE($1,'\\D','','g')||'%'))`,total=Number((await one(`SELECT COUNT(*) AS total FROM leads l WHERE ${filter}`,[q])).total),pages=Math.max(1,Math.ceil(total/pageSize)),page=Math.min(pages,Math.max(1,Number(url.searchParams.get('page'))||1)),offset=(page-1)*pageSize,rows=await many(`SELECT l.*,CASE WHEN EXISTS(SELECT 1 FROM orders o WHERE o.lead_id=l.id AND o.status='paid' AND o.amount<=${MAX_REPORTED_ORDER_AMOUNT}) THEN 'customer' ELSE l.status END AS display_status FROM leads l WHERE ${filter} ORDER BY l.created_at DESC LIMIT $2 OFFSET $3`,[q,pageSize,offset]),locked=!leadAccessOk(req),items=locked?rows.map(redactLead):rows;return json(res,200,{items,locked,pagination:{page,pageSize,total,pages},query:q})}
    if(req.method==='GET'&&url.pathname==='/api/admin/dashboard'){const [counts,automations]=await Promise.all([one(`SELECT (SELECT COUNT(*) FROM leads) leads,(SELECT COUNT(DISTINCT lead_id) FROM orders WHERE status='paid' AND amount<=${MAX_REPORTED_ORDER_AMOUNT}) buyers,(SELECT COUNT(*) FROM orders WHERE amount<=${MAX_REPORTED_ORDER_AMOUNT}) attempts,(SELECT COUNT(*) FROM orders WHERE status='declined' AND amount<=${MAX_REPORTED_ORDER_AMOUNT}) declined,(SELECT COALESCE(SUM(amount),0) FROM orders WHERE status='paid' AND amount<=${MAX_REPORTED_ORDER_AMOUNT}) revenue,(SELECT COUNT(*) FROM events WHERE type='page_view') page_views`),many('SELECT * FROM automations ORDER BY created_at DESC')]),leads=Number(counts.leads),buyers=Number(counts.buyers),revenue=Number(counts.revenue);return json(res,200,{updatedAt:now(),stats:{leads,buyers,attempts:Number(counts.attempts),declined:Number(counts.declined),revenue,pageViews:Number(counts.page_views),rate:leads?((buyers/leads)*100).toFixed(1):'0.0'},leads:[],orders:[],automations,messages:[]})}
    if(req.method==='POST'&&url.pathname==='/api/admin/leads'){const input=await body(req);input.source='admin';const result=await upsertLead(input);await addEvent(result.lead.id,'opt_in',{metadata:{source:'admin'}});if(result.created)await scheduleAutomations(result.lead);return json(res,201,{ok:true,id:Number(result.lead.id)})}
    if(req.method==='POST'&&url.pathname==='/api/admin/automations'){const input=await body(req),trigger=['opt_in','conversion'].includes(input.trigger_event)?input.trigger_event:'opt_in';if(!['email','sms'].includes(input.channel))return json(res,400,{error:'Invalid channel'});const stamp=now();if(input.id)await run('UPDATE automations SET name=$1,channel=$2,delay_minutes=$3,subject=$4,message=$5,enabled=$6,trigger_event=$7,updated_at=$8 WHERE id=$9',[input.name,input.channel,Number(input.delay_minutes),input.subject||'',input.message,Boolean(input.enabled),trigger,stamp,input.id]);else await run('INSERT INTO automations(name,channel,delay_minutes,subject,message,enabled,trigger_event,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8)',[input.name,input.channel,Number(input.delay_minutes),input.subject||'',input.message,Boolean(input.enabled),trigger,stamp]);return json(res,201,{ok:true})}
  }
  return json(res,404,{error:'Not found'})
}

export async function handler(req,res){try{let url=new URL(req.url,`http://${req.headers.host||'localhost'}`);const rewrittenPath=url.searchParams.get('__path');if(rewrittenPath){url=new URL(rewrittenPath,`http://${req.headers.host||'localhost'}`);for(const[key,value]of new URL(req.url,`http://${req.headers.host||'localhost'}`).searchParams)if(key!=='__path')url.searchParams.append(key,value)}if(/^\/thankyou-\d+\/?$/.test(url.pathname)){res.writeHead(302,{location:`/thankyou${url.search}`,'cache-control':'no-store'});return res.end()}if(url.pathname.startsWith('/api/'))return await api(req,res,url);if(url.pathname==='/checkout')return stream(join(root,'public','checkout.html'),res,'public, max-age=60, stale-while-revalidate=3600');if(url.pathname==='/member-login'||url.pathname==='/member-login/')return stream(join(root,'public','member-login.html'),res,'no-store');if(url.pathname==='/dashboard')return stream(join(root,'public','member-shell.html'),res,'no-store');if(url.pathname==='/admin'||url.pathname==='/admin/'){return stream(join(root,'public',adminOk(req)?'admin.html':'admin-login.html'),res,'no-store')}if(url.pathname.startsWith('/assets/'))return stream(join(root,'public',url.pathname.slice(8)),res,'public, max-age=300, stale-while-revalidate=86400');const safe=normalize(url.pathname).replace(/^(\.\.[/\\])+/,'');let target=join(root,safe);if(url.pathname==='/')target=join(root,'index.html');else if(existsSync(target)&&statSync(target).isDirectory())target=join(target,'index.html');else if(!extname(target))target=join(root,safe,'index.html');if(!existsSync(target)||!statSync(target).isFile()){res.writeHead(404);return res.end('Not found')}if(extname(target)==='.html'){let html=syncOfferPricing(url.pathname,await readFile(target,'utf8'));html=html.replace(/href=(['"])https:\/\/getwificode\.com\//gi,'href=$1/').replaceAll('/thankyou-320683','/thankyou').replaceAll('\\u002Fthankyou-320683','\\u002Fthankyou').replaceAll('https://perpetualincome365.convertri.com/7figure-everwebinar-registration#aff=DigitalAvalon&amp;cam=membersarea','/webinar').replaceAll('https:\\u002F\\u002Fperpetualincome365.convertri.com\\u002F7figure-everwebinar-registration#aff=DigitalAvalon&cam=membersarea','\\u002Fwebinar');if(!html.includes('/assets/tracker.js'))html=html.replace(/<\/body>/i,'<script src="/assets/tracker.js" defer></script></body>');res.writeHead(200,{'content-type':types['.html'],'cache-control':'public, max-age=60, stale-while-revalidate=3600'});return res.end(html)}return stream(target,res)}catch(error){console.error(error);return json(res,500,{error:'Server error'})}}

export default handler;

if(!process.env.VERCEL){createServer(handler).listen(port,()=>console.log(`MoneyLabs: http://localhost:${port} | Admin: http://localhost:${port}/admin`));setInterval(()=>processDueMessages().catch(console.error),15000).unref();processDueMessages().catch(console.error)}
