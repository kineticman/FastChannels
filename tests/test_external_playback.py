"""Exercise both Disney TVE playback paths with a real catalog and no live account."""
import json
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
import requests
from flask import Flask

from app.extensions import db
from app.models import AppSettings, Channel, Feed, Source
from app.routes import external_player, play
from app.scrapers.disney_tve import DisneyTVEScraper as Disney
from app.tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

API = '/api/external-player/v1'
AUTH = {'Authorization': 'Bearer test'}
KEY = {'X-FC-Key-URI': 'skd://abc?name=value'}
TUNE = dict(source='disney_tve', channel_id='vid', drm='fairplay')
BASE = 'http://localhost/play/disney_tve'
LICENSE = BASE + '/fairplay/license?channel_id=vid'


def response(content, status=200):
    result = requests.Response()
    result.status_code = status
    result._content = content
    return result


@pytest.fixture
def client(monkeypatch):
    app = Flask(__name__)
    app.config.update(TESTING=True, SQLALCHEMY_DATABASE_URI='sqlite://')
    db.init_app(app)
    app.register_blueprint(external_player.external_player_bp, url_prefix=API)
    app.register_blueprint(play.play_bp)
    monkeypatch.setattr(external_player.fc_player_bridge, 'external_player_token', lambda: 'test')
    monkeypatch.setattr(play, '_amazon_sht_redis', lambda: None)
    monkeypatch.setattr(Disney, 'play_manifest_check', False, raising=False)
    monkeypatch.setattr(Disney, '_bam_token', Mock(side_effect=AssertionError('unexpected mint')))
    monkeypatch.setattr(requests.sessions.Session, 'send', Mock(side_effect=AssertionError('network')))
    with app.app_context():
        db.create_all()
        source = Source(name='disney_tve', display_name='Disney')
        db.session.add(Channel(source=source, source_channel_id='vid', name='ABC',
                               stream_url='disney-tve://003/vid/test?free=1', stream_type='hls'))
        db.session.commit()
        yield app.test_client()


def tune(client, **changes):
    return client.post(API + '/playback', json={**TUNE, **changes}, headers=AUTH)


def test_discovery_and_auth(client, monkeypatch):
    assert 'playback' in client.get(API + '/capabilities', headers=AUTH).json['capabilities']
    assert client.get(API + '/channels', headers=AUTH).json['channels'][0]['drm'] == ['widevine', 'fairplay']
    assert not Disney._bam_token.called
    assert client.post(API + '/playback', json=TUNE).status_code == 401
    monkeypatch.setattr(external_player.fc_player_bridge, 'external_player_token', lambda: '')
    assert tune(client).status_code == 503


@pytest.mark.parametrize('body', [None, [], {}, {**TUNE, 'drm': []}, {**TUNE, 'drm': 'unknown'},
                                  {**TUNE, 'direct': True}, {**TUNE, 'channel_id': ' '}])
def test_bad_request(client, body):
    result = client.post(API + '/playback', json=body, headers=AUTH)
    assert (result.status_code, result.json['code']) == (400, 'bad_request')


def test_catalog_checks_before_resolution(client):
    settings = AppSettings.get()
    settings.external_player_feed_slug = 'limited'
    db.session.add(Feed(name='Limited', slug='limited', is_enabled=True, filters={'channel_ids': [999]}))
    db.session.commit()
    result = tune(client)
    assert (result.status_code, result.json['code']) == (404, 'not_available')
    assert client.post(LICENSE, headers=KEY, data=b'spc').status_code == 404
    settings.external_player_feed_slug = None
    Channel.query.one().retire_at = datetime(2000, 1, 1, tzinfo=timezone.utc)
    db.session.commit()
    result = tune(client)
    assert (result.status_code, result.json['code']) == (410, 'retired')
    assert not Disney._bam_token.called


@pytest.mark.parametrize('error,code', [(TVENotAuthorizedError, 'not_in_plan'),
                                         (TVEAuthError, 'sign_in_needed'),
                                         (RuntimeError, 'provider_error')])
def test_provider_failure(client, monkeypatch, error, code):
    monkeypatch.setattr(Disney, '_bam_token', Mock(side_effect=error('private')))
    result = tune(client)
    assert (result.status_code, result.json['code']) == (502, code)
    assert b'private' not in result.data


def test_no_fairplay_stream(client, monkeypatch):
    monkeypatch.setattr(Disney, 'resolve_fairplay', lambda self, url: None)
    result = tune(client)
    assert (result.status_code, result.json['code']) == (409, 'drm_not_available')


@pytest.fixture
def upstream(client, monkeypatch):
    def mint(url, body, token):
        encryption, = body['playback']['attributes']['encryption']
        assert url.endswith('/tve/' + {'cbcs': 'cbcs-high', 'ctr': 'ctr-regular'}[encryption])
        stream = {'sources': [{'slide': {'url': f'https://cdn/{encryption}.m3u8'}}],
                  'playbackRights': {'playbackRightsContext': f'rights-{encryption}'}}
        return response(json.dumps({'stream': stream}).encode())

    def token(scraper, brand):
        scraper._update_cache('disney_bam_tokens', {brand: {'token': 'secret'}})
        return 'secret'

    monkeypatch.setattr(Disney, '_bam_token', token)
    monkeypatch.setattr(Disney, '_post_playback', Mock(side_effect=mint))
    post = Mock(return_value=response(b'\x00license'))
    monkeypatch.setattr(requests, 'post', post)
    monkeypatch.setattr(requests, 'get', Mock(return_value=response(b'cert')))
    return post


def test_both_systems_keep_separate_rights_and_allow_renewal(client, upstream):
    result = tune(client)
    assert result.headers['Cache-Control'] == 'no-store'
    fp = result.json
    assert fp == dict(version=1, stream_url=BASE + '/vid/fairplay.m3u8', stream_type='hls',
                      drm=dict(type='fairplay', license_url=LICENSE, content_id='after_scheme',
                               certificate_url=BASE + '/fairplay/certificate?channel_id=vid'))
    wv = tune(client, drm='widevine').json
    assert wv == dict(version=1, stream_url=BASE + '/vid.m3u8', stream_type='hls',
                      drm=dict(type='widevine', license_url=BASE + '/license?channel_id=vid'))
    assert client.get(fp['drm']['certificate_url']).data == b'cert'
    assert requests.get.call_args.args[0] == Disney.fairplay_certificate_url
    for info, encryption, headers in ((fp, 'cbcs', KEY), (wv, 'ctr', {})):
        assert client.get(info['stream_url']).location == f'https://cdn/{encryption}.m3u8'
        for challenge in (b'\x00challenge', b'\x00renew'):
            result = client.post(info['drm']['license_url'], data=challenge, headers=headers)
            assert result.data == b'\x00license'
            assert '/' + info['drm']['type'] + '/' in upstream.call_args.args[0]
            sent = upstream.call_args.kwargs
            assert sent['data'] == challenge
            assert sent['headers']['Authorization'] == 'secret'
            assert sent['headers']['x-playback-rights-authorization'] == 'rights-' + encryption
    assert Disney._post_playback.call_count == 2


@pytest.mark.parametrize('status,body', [(403, b'private'), (200, b'{"error":"private"}'),
                                         (200, b''), (200, b'<html>private')])
def test_license_failure(client, upstream, status, body):
    upstream.return_value = response(body, status)
    result = client.post(LICENSE, headers=KEY, data=b'spc')
    assert result.status_code == 502 and b'private' not in result.data


def test_invalid_challenge(client):
    assert client.post(LICENSE, data=b'spc').status_code == 400
    assert client.post(LICENSE, headers=KEY).status_code == 400
    assert client.post(LICENSE, headers=KEY, data=b'a' * 131073).status_code == 413
    assert not Disney._bam_token.called


def test_expired_fairplay_session_renews_on_same_url(client, upstream):
    from app.models import SourceCache

    url = tune(client).json['drm']['license_url']
    cache = SourceCache.query.filter_by(cache_key='fairplay_sessions').one()
    cache.value = {key: {**session, 'expires_at': 0} for key, session in cache.value.items()}
    db.session.commit()
    assert client.post(url, data=b'renew', headers=KEY).data == b'\x00license'
    assert Disney._post_playback.call_count == 2


@pytest.mark.parametrize('drm,variant', [('fairplay', 'cbcs-high'), ('widevine', 'ctr-regular')])
def test_signed_in_tve(client, upstream, monkeypatch, drm, variant):
    Channel.query.one().stream_url = 'disney-tve://001/vid/abc'
    db.session.commit()
    auth = {'dtci': dict(client_id='client', device_fingerprint='device', mso_id='mso')}
    monkeypatch.setattr(Disney, '_mvpd_auth', lambda self: auth)
    monkeypatch.setattr(Disney, '_adobe_token', Mock(return_value='adobe-secret'))
    Disney._post_playback.side_effect = None
    Disney._post_playback.return_value = response(b'{"errors":[{"code":"not-entitled"}]}', 403)
    result = tune(client, drm=drm)
    assert (result.status_code, result.json['code']) == (502, 'not_in_plan')
    url, body, _ = Disney._post_playback.call_args.args
    assert url.endswith('/dtc-tve/' + variant)
    assert body['tveAuth']['accessToken'] == 'adobe-secret'
    assert b'adobe-secret' not in result.data
