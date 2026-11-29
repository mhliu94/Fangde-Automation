import base64
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock,patch
from urllib.error import URLError
from urllib.parse import parse_qs,urlsplit

from fangde.api import ApiClient,TradingApiClient,AuthenticationRequired,TransportError,load_session,save_session
from fangde.authentication import PASSWORD_PREFIX,LOGIN_PATH,UNLOCK_PATH,validate_profile,account_digest
from fangde.config import DEFAULTS,Settings
from fangde.session_import import inspect_export
from fangde.password_setup import configure_passwords,phone_cipher
from fangde.credential_export import build_profile

PORTFOLIO='/trade/index/portfolio'
ADD='/trade/index/orderActionAdd'
ACCOUNTS='/user/index/account_list'

def encoded(value):return base64.encodebytes(PASSWORD_PREFIX+value.encode()).decode()

def state():
    subject={'suid':'123','broker':'FD','trade_account':'TEST1','trade_key':'123_FD_TEST1_TRADE_TOKEN'}
    binding=hashlib.sha256(('fangde\0'+subject['suid']+'\0'+subject['trade_key']).encode()).hexdigest()
    return {'version':2,'identity':{'account_id':'TEST','subject_sha256':binding},
        'session':{'token':'old-login','trade_token':'old-trade'},'headers':{'Version':'7.7.1','Device-Id':'fake-device'},
        'authentication':{'version':1,'subject':subject,'login':{'fields':{'phone_rsa':'synthetic-rsa',
            'region':'CN','password':encoded('fake-login-password')},'signing_seed':'13800000000'},
            'trade_password':encoded('fake-trade-password')}}

def login(user=None):
    return {'status':0,'data':{'index':0,'list':[user or {'suid':123,'broker':'FD','trade_account':'TEST1','token':'new-login'}]}}

def unlock():return {'status':0,'data':{'tradeToken':'new-trade','random_code':''}}
def ok(data=None):return {'status':0,'data':{} if data is None else data}

class Sequence:
    def __init__(self,*items):self.items=list(items);self.calls=[];self.lock=threading.Lock()
    def open(self,request,**kwargs):
        with self.lock:
            self.calls.append(request)
            if not self.items:raise AssertionError('Unexpected extra request')
            actual=urlsplit(request.full_url).path
            index=0
            # These fresh preflight reads can arrive in either order. Writes
            # and session renewal still have to match the exact expected sequence.
            independent={"/app/setting/global","/quotes/stock/detail","/trade/index/portfolio","/trade/index/todayOrder",
                         "/user/index/account_list"}
            group=set()
            for i,(path,_) in enumerate(self.items[:5]):
                if path not in independent or path in group:
                    break
                group.add(path)
                if path==actual:
                    index=i
                    break
            if self.items[index][0]!=actual:raise AssertionError('Unexpected endpoint')
            path,result=self.items.pop(index)
        if isinstance(result,Exception):raise result
        return io.BytesIO(json.dumps(result).encode())

class AuthenticationTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        root=Path(temporary.name);data=copy.deepcopy(DEFAULTS);self.state=state()
        data['fangde']['accountId']='TEST';data['api']['subjectSha256']=self.state['identity']['subject_sha256']
        self.settings=Settings(data,root/'config.json',root)
        save_session(self.settings.session_path,self.state)

    def client(self,*sequence):
        self.opener=Sequence(*sequence)
        return TradingApiClient(self.settings,opener=self.opener)

    def test_logged_off_read_restores_login_and_trade_with_fresh_signature(self):
        client=self.client((PORTFOLIO,{'status':1001}),(LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with patch('fangde.authentication.time.time',return_value=2345):result=client.read('positions')
        self.assertTrue(result.ok)
        saved=load_session(self.settings.session_path)
        self.assertEqual(saved['session'],{'token':'new-login','trade_token':'new-trade'})
        login_request=self.opener.calls[1]
        self.assertEqual(urlsplit(login_request.full_url).hostname,'api-apimsg.techfx88.com')
        form=parse_qs(login_request.data.decode())
        self.assertEqual(form['_t'],['2345']);self.assertNotIn('token',form)
        self.assertEqual(form['_sign'],[hashlib.md5(b'138000000002345U7KK2GV5GH68').hexdigest()])
        self.assertNotIn('fake-',json.dumps(inspect_export(self.settings.session_path)))

    def test_locked_trade_renews_without_login(self):
        client=self.client((PORTFOLIO,{'status':1102}),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        self.assertTrue(client.read('positions').ok)
        self.assertEqual(load_session(self.settings.session_path)['session']['token'],'old-login')

    def test_empty_tokens_restore_both(self):
        self.state['session']={'token':'','trade_token':''};save_session(self.settings.session_path,self.state)
        client=self.client((LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        self.assertTrue(client.read('positions').ok)

    def test_missing_trade_checks_main_session_before_unlock(self):
        self.state['session']['trade_token']='';save_session(self.settings.session_path,self.state)
        client=self.client((ACCOUNTS,{'status':1001}),(LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        self.assertTrue(client.read('positions').ok)

    def test_bad_password_does_not_repeat_across_calls_or_clients(self):
        client=self.client((PORTFOLIO,{'status':1101}),(UNLOCK_PATH,{'status':1113,'info':'fake-trade-password'}),
                           (PORTFOLIO,{'status':1101}))
        with self.assertRaises(AuthenticationRequired) as caught:client.read('positions')
        self.assertNotIn('fake-',str(caught.exception))
        with self.assertRaises(AuthenticationRequired):ApiClient(self.settings,opener=self.opener).read('positions')
        self.assertEqual(len(self.opener.calls),3)
        self.assertTrue(load_session(self.settings.session_path)['authentication']['blocked']['trade'])

    def test_login_network_failure_persists_attempt_and_never_echoes_exception(self):
        client=self.client((PORTFOLIO,{'status':1001}),(LOGIN_PATH,URLError('fake-login-password')))
        with self.assertRaises(AuthenticationRequired) as caught:client.read('positions')
        self.assertNotIn('fake-',str(caught.exception))
        self.assertTrue(load_session(self.settings.session_path)['authentication']['blocked']['login'])

    def test_different_account_response_keeps_original_tokens(self):
        wrong={'suid':987,'broker':'FD','trade_account':'OTHER','token':'wrong-token'}
        client=self.client((PORTFOLIO,{'status':1001}),(LOGIN_PATH,login(wrong)))
        with self.assertRaises(AuthenticationRequired):client.read('positions')
        self.assertEqual(load_session(self.settings.session_path)['session'],self.state['session'])

    def test_selects_exact_account_instead_of_response_index(self):
        response=login();response['data']['list'].insert(0,{'suid':456,'broker':'FD','trade_account':'OTHER','token':'wrong-token'})
        client=self.client((PORTFOLIO,{'status':1001}),(LOGIN_PATH,response),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        self.assertTrue(client.read('positions').ok)
        self.assertEqual(load_session(self.settings.session_path)['session']['token'],'new-login')

    def test_additional_verification_stops_without_followup_requests(self):
        challenge=unlock();challenge['data']['random_code']='synthetic-challenge'
        client=self.client((PORTFOLIO,{'status':1101}),(UNLOCK_PATH,challenge))
        with self.assertRaises(AuthenticationRequired):client.read('positions')
        self.assertEqual(len(self.opener.calls),2)
        self.assertEqual(load_session(self.settings.session_path)['session']['trade_token'],'old-trade')

    def test_profile_mismatch_stops_before_network(self):
        self.state['authentication']['subject']['trade_account']='OTHER';save_session(self.settings.session_path,self.state)
        client=self.client()
        with self.assertRaises(AuthenticationRequired):client.read('positions')
        self.assertEqual(self.opener.calls,[])

    def ticket(self):
        return {'counter_id':'ST/US/TEST','action':'1','order_type':'LO','price':'1',
                'quantity':'1','_reference_price':'1','force_only_rth':'1'}

    def test_write_recovers_before_send_then_never_replays_auth_rejection(self):
        client=self.client((ACCOUNTS,{'status':1001}),(LOGIN_PATH,login()),(ACCOUNTS,ok()),
                           (UNLOCK_PATH,unlock()),(ADD,{'status':1001}))
        before=Mock()
        with self.assertRaises(AuthenticationRequired) as caught:
            client.write('submit',self.ticket(),before_send=before)
        before.assert_called_once()
        self.assertEqual(len(self.opener.calls),5)
        self.assertEqual(caught.exception.diagnostics(),
                         {'scope':'login','api_code':1001,'http_status':200,'endpoint':ADD})
        fields=parse_qs(self.opener.calls[-1].data.decode())
        self.assertEqual(fields['token'],['new-login'])
        self.assertEqual(fields['tradeToken'],['new-trade'])

    def test_successful_holdings_read_does_not_skip_fresh_trade_unlock(self):
        client=self.client((PORTFOLIO,ok()),(ACCOUNTS,ok()),(UNLOCK_PATH,unlock()),
                           (ADD,ok({'order_no':'synthetic-order'})))
        self.assertTrue(client.read('positions').ok)
        self.assertEqual(load_session(self.settings.session_path)['session']['trade_token'],'old-trade')
        def before():
            self.assertEqual(len(self.opener.calls),3)
            self.assertEqual(load_session(self.settings.session_path)['session']['trade_token'],'new-trade')
        marker=Mock(side_effect=before)
        result=client.write('submit',self.ticket(),before_send=marker)
        self.assertEqual(result['order_id_str'],'synthetic-order')
        marker.assert_called_once()
        self.assertEqual(len(self.opener.calls),4)
        self.assertEqual(parse_qs(self.opener.calls[-1].data.decode())['tradeToken'],['new-trade'])

    def test_each_write_unlocks_even_with_a_token_from_the_previous_write(self):
        next_unlock=ok({'tradeToken':'next-trade','random_code':''})
        client=self.client((ACCOUNTS,ok()),(UNLOCK_PATH,unlock()),(ADD,ok({'order_no':'first'})),
                           (ACCOUNTS,ok()),(UNLOCK_PATH,next_unlock),(ADD,ok({'order_no':'second'})))
        for identifier in ('first','second'):
            self.assertEqual(client.write('submit',self.ticket(),before_send=lambda:None)['order_id_str'],identifier)
        self.assertEqual(parse_qs(self.opener.calls[-1].data.decode())['tradeToken'],['next-trade'])

    def test_read_pool_refuses_financial_and_foreign_routes_before_dial(self):
        from fangde.api import READ_PATHS
        from fangde.prepared_https import ReadOnlyHTTPS
        from urllib.request import Request
        pool = ReadOnlyHTTPS("example.invalid", READ_PATHS.values(), None, 4096)
        for url in ("https://example.invalid/trade/index/orderActionAdd", "https://other.invalid/app/setting/global"):
            with self.assertRaisesRegex(ValueError, "read-only"):
                pool.open(Request(url), timeout=1)
        pool.close()

    def test_prepared_login_does_not_dispatch_for_an_unnumbered_order(self):
        from fangde.api import AcceptedWithoutOrderNumber
        cancel = "/trade/index/orderActionCancel"
        for numbered in (True, False):
            with self.subTest(numbered=numbered):
                save_session(self.settings.session_path, self.state)
                checked = threading.Event()
                calls = []
                def open_request(request, **kwargs):
                    path = urlsplit(request.full_url).path
                    calls.append(path)
                    if path == ACCOUNTS:
                        if calls.count(ACCOUNTS) == 2:
                            checked.set()
                        data = ok()
                    elif path == UNLOCK_PATH:
                        data = unlock()
                    elif path == ADD:
                        assert checked.wait(2)
                        data = ok({"order_no":"exact"} if numbered else {})
                    else:
                        assert path == cancel and numbered
                        data = ok()
                    return io.BytesIO(json.dumps(data).encode())
                client = TradingApiClient(self.settings, opener=Mock(open=open_request))
                client.start_preconnect()
                try:
                    if numbered:
                        response = client.submit_ioc(self.ticket(), before_send=lambda:None)
                        assert response["order_id_str"] == "exact" and cancel not in calls
                        proof = client.prepare_cancel("exact")
                        client.write("withdraw", {"order_id":"exact"}, before_send=lambda:None, cancel_check=proof)
                    else:
                        with self.assertRaises(AcceptedWithoutOrderNumber):
                            client.submit_ioc(self.ticket(), before_send=lambda:None)
                        assert not client._ticket_checks
                    assert calls.count(ADD) == 1 and calls.count(cancel) == int(numbered)
                    assert calls.count(ACCOUNTS) == 2 and calls.count(UNLOCK_PATH) == 1 + int(numbered)
                finally:
                    client.close_preconnect()

    def test_exact_cancel_gets_its_own_one_use_password_unlock(self):
        cancel = "/trade/index/orderActionCancel"
        client = self.client((ACCOUNTS, ok()), (UNLOCK_PATH, unlock()), (ADD, ok({"order_no":"exact"})),
                             (ACCOUNTS, ok()), (UNLOCK_PATH, unlock()), (cancel, ok()))
        client.write("submit", self.ticket(), before_send=lambda:None)
        check = client.prepare_cancel("exact")
        assert [urlsplit(q.full_url).path for q in self.opener.calls].count(UNLOCK_PATH) == 2
        client.write("withdraw", {"order_id":"exact"}, before_send=lambda:None, cancel_check=check)
        assert check.used and not self.opener.items

    def test_invalid_cancel_authorization_requires_fresh_unlock(self):
        cancel = "/trade/index/orderActionCancel"
        for change in ("ticket","stop","age","rotated","used"):
            with self.subTest(change=change):
                save_session(self.settings.session_path, self.state)
                client = self.client((ACCOUNTS, ok()), (UNLOCK_PATH, unlock()), (ACCOUNTS, ok()))
                check = client.prepare_cancel("exact")
                local = load_session(self.settings.session_path)
                if change == "age":check.checked_at -= 5
                if change == "used":check.used = True
                if change == "rotated":local["session"]["trade_token"] = "later-token"
                if change == "stop":local["authentication"]["blocked"]["trade"] = True
                save_session(self.settings.session_path, local)
                marker = Mock()
                ticket = "other" if change=="ticket" else "exact"
                if change == "stop":
                    with self.assertRaises(AuthenticationRequired):
                        client.write("withdraw", {"order_id":ticket}, before_send=marker, cancel_check=check)
                    marker.assert_not_called()
                else:
                    self.opener.items.extend([(UNLOCK_PATH, unlock()), (cancel, ok())])
                    client.write("withdraw", {"order_id":ticket}, before_send=marker, cancel_check=check)
                    marker.assert_called_once()
                assert not self.opener.items

    def test_failed_preflight_does_not_mark_or_dispatch_order(self):
        client=self.client((ACCOUNTS,ok()),(UNLOCK_PATH,{'status':1107}),(ACCOUNTS,ok()))
        before=Mock()
        with self.assertRaises(AuthenticationRequired) as caught:
            client.write('submit',self.ticket(),before_send=before)
        self.assertEqual(caught.exception.api_code,1107)
        self.assertEqual(caught.exception.endpoint,UNLOCK_PATH)
        with self.assertRaisesRegex(AuthenticationRequired,'earlier password attempt'):
            client.write('submit',self.ticket(),before_send=before)
        before.assert_not_called()
        self.assertEqual(len(self.opener.calls),3)
        self.assertTrue(load_session(self.settings.session_path)['authentication']['blocked']['trade'])

    def test_preflight_verification_challenge_prevents_submission(self):
        challenge=unlock();challenge['data']['random_code']='synthetic-challenge'
        client=self.client((ACCOUNTS,ok()),(UNLOCK_PATH,challenge))
        before=Mock()
        with self.assertRaisesRegex(AuthenticationRequired,'additional verification'):
            client.write('submit',self.ticket(),before_send=before)
        before.assert_not_called()
        self.assertEqual(len(self.opener.calls),2)

    def test_uncertain_order_is_never_replayed(self):
        client=self.client((ACCOUNTS,ok()),(UNLOCK_PATH,unlock()),(ADD,URLError('lost response')))
        with self.assertRaises(TransportError):client.write('submit',self.ticket(),before_send=lambda:None)
        self.assertEqual(len(self.opener.calls),3)

    def test_authentication_attempts_are_bounded_on_repeated_expiry(self):
        client=self.client((PORTFOLIO,{'status':1001}),(LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,{'status':1001}))
        with self.assertRaises(AuthenticationRequired):client.read('positions')
        self.assertEqual(len(self.opener.calls),4)

    def test_explicit_retry_is_required_to_clear_interrupted_attempt(self):
        self.state['authentication']['blocked']={'login':True,'trade':True};save_session(self.settings.session_path,self.state)
        client=self.client((LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with self.assertRaises(AuthenticationRequired):client.authenticate()
        self.assertEqual(self.opener.calls,[])
        self.assertTrue(client.authenticate(retry=True)['holdings_verified'])
        self.assertEqual(load_session(self.settings.session_path)['authentication']['blocked'],{})

    def test_email_login_has_no_phone_signature(self):
        profile=self.state['authentication'];profile['login']={'fields':{'email':'synthetic@example.invalid',
            'password':encoded('fake-login-password')},'signing_seed':None}
        save_session(self.settings.session_path,self.state)
        client=self.client((LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        client.authenticate()
        self.assertNotIn('_sign',parse_qs(self.opener.calls[0].data.decode()))

    def test_invalid_password_encoding_is_rejected_locally(self):
        for value in ('plain-password','!!!!',base64.b64encode(b'wrong-prefix').decode()):
            profile=state();profile['authentication']['trade_password']=value
            with self.assertRaises(AuthenticationRequired):validate_profile(profile)

    def test_concurrent_clients_renew_only_once(self):
        # Both reads can now be in flight with the old session. Force that race
        # and verify only one reader renews; the other reuses the fresh tokens.
        barrier = threading.Barrier(2)
        calls = []
        def open_request(request, **kwargs):
            path = urlsplit(request.full_url).path
            calls.append(path)
            fields = parse_qs((request.data or b'').decode())
            if path == LOGIN_PATH:
                response = login()
            elif path == UNLOCK_PATH:
                response = unlock()
            elif path == PORTFOLIO:
                if fields['token'] == ['old-login']:
                    barrier.wait(2)
                    response = {'status': 1001}
                else:
                    self.assertEqual(fields['token'], ['new-login'])
                    response = ok()
            else:
                raise AssertionError('Unexpected endpoint')
            return io.BytesIO(json.dumps(response).encode())
        opener = Mock(open=Mock(side_effect=open_request))
        def read():return ApiClient(self.settings,opener=opener).read('positions').ok
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(lambda _:read(),range(2))),[True,True])
        self.assertEqual(calls.count(LOGIN_PATH), 1)
        self.assertEqual(calls.count(UNLOCK_PATH), 1)
        self.assertEqual(calls.count(PORTFOLIO), 4)

    def test_local_password_setup_verifies_reads_before_replacing_export(self):
        client=self.client((LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with patch('fangde.password_setup.phone_cipher',return_value='fresh-cipher'):
            result=configure_passwords(self.settings.session_path,'13800000000','CN',
                                      'fake-login-password','fake-trade-password',opener=self.opener)
        self.assertTrue(result['holdings_verified'])
        saved=load_session(self.settings.session_path)
        self.assertEqual(saved['session']['token'],'new-login')
        self.assertEqual(saved['version'],3)
        self.assertEqual(saved['identity']['subject_sha256'],account_digest(saved['authentication']['subject']))

    def test_password_setup_wrong_account_preserves_export(self):
        wrong={'suid':987,'broker':'FD','trade_account':'OTHER','token':'wrong-token'}
        client=self.client((LOGIN_PATH,login(wrong)))
        before=self.settings.session_path.read_bytes()
        with patch('fangde.password_setup.phone_cipher',return_value='fresh-cipher'):
            with self.assertRaises(AuthenticationRequired):
                configure_passwords(self.settings.session_path,'13800000000','CN',
                                    'fake-login-password','fake-trade-password',opener=self.opener)
        self.assertEqual(self.settings.session_path.read_bytes(),before)

    def test_phone_encryption_uses_fresh_rsa_padding(self):
        first,second=phone_cipher('13800000000'),phone_cipher('13800000000')
        self.assertEqual(len(base64.b64decode(first)),256)
        self.assertNotEqual(first,second)

    def test_password_setup_matches_selected_broker_when_global_key_is_shared(self):
        subject=self.state['authentication']['subject'];subject['trade_key']='123_TRADE_TOKEN'
        binding=hashlib.sha256(b'fangde\0' + b'123\0' + b'123_TRADE_TOKEN').hexdigest()
        self.state['identity']['subject_sha256']=binding;save_session(self.settings.session_path,self.state)
        response=login();response['data']['list'].append({'suid':123,'broker':'OTHER','trade_account':'OTHER1','token':'wrong-token'})
        client=self.client((LOGIN_PATH,response),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with patch('fangde.password_setup.phone_cipher',return_value='fresh-cipher'):
            result=configure_passwords(self.settings.session_path,'13800000000','CN',
                                      'fake-login-password','fake-trade-password',opener=self.opener)
        self.assertTrue(result['holdings_verified'])
        self.assertEqual(load_session(self.settings.session_path)['session']['token'],'new-login')

    def test_first_password_setup_reads_active_account_before_login(self):
        self.state.pop('authentication');save_session(self.settings.session_path,self.state)
        user=login()['data']['list'][0]
        client=self.client(('/user/index/info',ok(user)),(LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with patch('fangde.password_setup.phone_cipher',return_value='fresh-cipher'):
            self.assertTrue(configure_passwords(self.settings.session_path,'13800000000','CN',
                'fake-login-password','fake-trade-password',opener=self.opener)['holdings_verified'])

    def test_capture_export_checks_current_token_and_signature(self):
        from urllib.parse import urlencode
        profile=self.state['authentication']
        form={**profile['login']['fields'],'_t':'1234',
              '_sign':hashlib.md5(b'138000000001234U7KK2GV5GH68').hexdigest()}
        response=login();response['data']['list'][0]['token']='old-login'
        row={'host':'api-apimsg.techfx88.com','path':LOGIN_PATH,'method':'POST',
             'response_status':200,'response_body':json.dumps(response),'request_body':urlencode(form),
             'request_headers':{'Device-Id':'fake-device'},'signing_seed':'13800000000'}
        path=self.settings.root/'capture.jsonl';path.write_text(json.dumps(row)+'\n')
        result=build_profile(self.state,path,profile['trade_password'])
        self.assertEqual(result['subject'],profile['subject'])
        row['signing_seed']='13900000000';path.write_text(json.dumps(row)+'\n')
        with self.assertRaises(AuthenticationRequired):build_profile(self.state,path,profile['trade_password'])

    def test_cancellation_auth_rejection_is_not_replayed(self):
        path='/trade/index/orderActionCancel'
        client=self.client((ACCOUNTS,ok()),(UNLOCK_PATH,unlock()),(path,{'status':1102}))
        before=Mock()
        with self.assertRaises(AuthenticationRequired):client.write('withdraw',{'order_id':'synthetic-order'},before_send=before)
        before.assert_called_once();self.assertEqual(len(self.opener.calls),3)
        self.assertEqual(parse_qs(self.opener.calls[-1].data.decode())['tradeToken'],['new-trade'])

    def test_version_three_rejects_other_broker_sharing_a_global_trade_key(self):
        original=state();original['version']=3
        subject=original['authentication']['subject'];subject['trade_key']='123_TRADE_TOKEN'
        original['identity']['subject_sha256']=account_digest(subject)
        validate_profile(original)
        wrong=copy.deepcopy(original);wrong['authentication']['subject']['broker']='OTHER'
        with self.assertRaises(AuthenticationRequired):validate_profile(wrong)

    def test_version_three_password_setup_can_renew_existing_profile(self):
        self.state['version']=3
        self.state['identity']['subject_sha256']=account_digest(self.state['authentication']['subject'])
        save_session(self.settings.session_path,self.state)
        client=self.client((LOGIN_PATH,login()),(UNLOCK_PATH,unlock()),(PORTFOLIO,ok()))
        with patch('fangde.password_setup.phone_cipher',return_value='fresh-cipher'):
            result=configure_passwords(self.settings.session_path,'13800000000','CN',
                                      'fake-login-password','fake-trade-password',opener=self.opener)
        self.assertEqual(result['subject_sha256'],self.state['identity']['subject_sha256'])
