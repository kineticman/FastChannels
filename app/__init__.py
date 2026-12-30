import os
import logging
import secrets
from flask import Flask, g, jsonify, request
from werkzeug.exceptions import HTTPException
from werkzeug.middleware.proxy_fix import ProxyFix
from .extensions import db
from .config import Config, VERSION
from . import logfile
from .schema import ensure_runtime_schema
from .models import AppSettings, Channel, Source
from .timezone_utils import format_datetime, write_timezone_cache
from .version_check import get_version_status

def _ensure_sqlite_parent_dir(database_uri: str | None) -> None:
    if not database_uri or not database_uri.startswith("sqlite:"):
        return

    path = database_uri[len("sqlite:"):]
    if path.startswith("////"):
        fs_path = path[3:]
    elif path.startswith("///"):
        fs_path = path[2:]
    else:
        return

    parent = os.path.dirname(fs_path)
    if parent:
        os.makedirs(parent, exist_ok=True)


_SECRET_KEY_PATH = os.environ.get('FASTCHANNELS_SECRET_KEY_FILE', '/data/.secret_key')


def _stored_secret_key() -> str | None:
    """A random key kept in /data, made on first boot. The 'dev-secret' default
    is public, and the key signs URLs that play routes relay (ViX segments), so
    a guessable key turns those routes into an open proxy. Every gunicorn and
    RQ process calls this at once on boot: the key is written to a temp file and
    hard-linked into place, so exactly one process creates it and none reads a
    half-written file."""
    try:
        with open(_SECRET_KEY_PATH) as f:
            key = f.read().strip()
        if key:
            return key
    except FileNotFoundError:
        pass
    except OSError:
        return None
    tmp = f'{_SECRET_KEY_PATH}.{os.getpid()}.tmp'
    try:
        os.makedirs(os.path.dirname(_SECRET_KEY_PATH), exist_ok=True)
        with open(tmp, 'w') as f:
            f.write(secrets.token_hex(32))
        os.chmod(tmp, 0o600)
        try:
            os.link(tmp, _SECRET_KEY_PATH)
        except FileExistsError:
            pass
        with open(_SECRET_KEY_PATH) as f:
            return f.read().strip() or None
    except OSError:
        return None
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def create_app(config_class=Config):
    logfile.setup()
    app = Flask(__name__)

    @app.before_request
    def assign_request_id():
        incoming = (request.headers.get('X-Request-ID') or '').strip()
        g.request_id = incoming[:80] if incoming else secrets.token_hex(8)

    @app.after_request
    def attach_request_diagnostics(response):
        request_id = getattr(g, 'request_id', None)
        if request_id:
            response.headers['X-FastChannels-Request-ID'] = request_id
        failure_stage = getattr(g, 'failure_stage', None)
        if failure_stage and response.status_code >= 500:
            response.headers['X-FastChannels-Failure-Stage'] = failure_stage
        return response

    @app.errorhandler(Exception)
    def handle_unexpected_error(exc):
        if isinstance(exc, HTTPException):
            return exc
        path = request.path or ''
        if '/license' in path or '/certificate' in path:
            stage = 'license'
        elif '/watch/' in path:
            stage = 'watch-page'
        elif '/dash.mpd' in path or path.endswith('.m3u8'):
            stage = 'manifest'
        elif '/play' in path:
            stage = 'resolve'
        else:
            stage = 'server'
        g.failure_stage = stage
        request_id = getattr(g, 'request_id', '-')
        logging.getLogger(__name__).exception(
            '[http-error] request_id=%s stage=%s method=%s path=%s',
            request_id, stage, request.method, path,
        )
        return jsonify({
            'error': 'Internal server error',
            'request_id': request_id,
            'failure_stage': stage,
            'path': path,
        }), 500

    # Trust X-Forwarded-Proto/Host/Port from reverse proxies (Nginx, Traefik, Caddy, etc.)
    # so that request.host_url reflects the public scheme/host/port instead of the
    # internal connection details. x_port ensures standard ports (80/443) are not
    # appended to generated URLs when the proxy forwards X-Forwarded-Port.
    app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1, x_port=1)
    app.config.from_object(config_class)
    if app.config.get('SECRET_KEY') == 'dev-secret':
        app.config['SECRET_KEY'] = _stored_secret_key() or secrets.token_hex(32)
    _ensure_sqlite_parent_dir(app.config.get("SQLALCHEMY_DATABASE_URI"))

    docs_ref = (os.environ.get('FC_DOCS_REF') or 'development').strip()

    def docs_url(path: str) -> str:
        """GitHub link to a file under docs/, on the branch or release tag this
        image was built from (FC_DOCS_REF, set in the Dockerfile and the publish
        workflow), so links never need editing when code moves to main."""
        return f'https://github.com/kineticman/FastChannels/blob/{docs_ref}/docs/{path}'

    @app.context_processor
    def inject_version():
        from .lite import channels_for_ui, ui_context
        settings = AppSettings.get()
        try:
            pending_review_count = channels_for_ui(
                Channel.query.join(Source)
                .filter(Channel.review_state == 'pending', Source.is_enabled == True)
            ).count()
        except Exception:
            # Never let a count query break page rendering (e.g. mid-migration).
            pending_review_count = 0
        return {
            'ui': ui_context(),
            'app_version': VERSION,
            'docs_url': docs_url,
            'app_timezone_name': settings.effective_timezone_name(),
            'pending_review_count': pending_review_count,
            'update_status': get_version_status(
                VERSION,
                enabled=app.config.get('VERSION_CHECK_ENABLED', True),
                repo=app.config.get('VERSION_CHECK_REPO', 'kineticman/FastChannels'),
                ttl_hours=app.config.get('VERSION_CHECK_TTL_HOURS', 12),
            ),
        }

    from .channel_tags import is_event_channel
    app.jinja_env.globals['is_event_channel'] = is_event_channel

    @app.template_filter('localtime')
    def localtime_filter(dt):
        """Format a UTC datetime in the user-selected timezone."""
        settings = AppSettings.get()
        return format_datetime(dt, timezone_name=settings.effective_timezone_name())

    db.init_app(app)
    with app.app_context():
        from sqlalchemy import event
        import sqlite3 as _sqlite3

        sqlite_path = db.engine.url.database if db.engine.dialect.name == 'sqlite' else None

        def _sqlite_file_identity():
            if not sqlite_path or sqlite_path == ':memory:':
                return None
            try:
                stat = os.stat(sqlite_path)
                return stat.st_dev, stat.st_ino
            except OSError:
                return None

        @event.listens_for(db.engine, "connect")
        def _set_sqlite_pragmas(dbapi_conn, record):
            if isinstance(dbapi_conn, _sqlite3.Connection):
                dbapi_conn.execute("PRAGMA journal_mode=WAL")
                dbapi_conn.execute("PRAGMA busy_timeout=30000")
                dbapi_conn.execute("PRAGMA foreign_keys=ON")
                record.info['sqlite_file_identity'] = _sqlite_file_identity()

        @event.listens_for(db.engine, "checkout")
        def _reopen_replaced_sqlite(dbapi_conn, record, proxy):
            # Gunicorn preload and RQ can retain pooled connections to the old
            # inode after a restore. Recycle them before the next transaction.
            if (isinstance(dbapi_conn, _sqlite3.Connection)
                    and record.info.get('sqlite_file_identity') != _sqlite_file_identity()):
                from sqlalchemy.exc import DisconnectionError
                raise DisconnectionError('SQLite database was replaced by a restore')

        from .db_lock_watch import install as _install_db_lock_watch
        _install_db_lock_watch(db.engine)

        # Fresh installs need the base tables before any startup path queries
        # AppSettings (for timezone cache, template globals, etc.).
        from sqlalchemy import inspect
        fresh_install = not inspect(db.engine).has_table('app_settings')
        db.create_all()
        # Skip schema migration if the entrypoint already ran it (FC_SCHEMA_READY=1).
        # This prevents write-write lock contention when the worker and gunicorn
        # both call create_app() simultaneously at container startup — and, since
        # every request-time `import app.worker` re-triggers this module's
        # `create_app()` too, it must stay a no-op write on the hot path or every
        # such call takes a DB write lock and can stall concurrent requests.
        import os as _os
        if not _os.environ.get('FC_SCHEMA_READY'):
            # ensure_runtime_schema() also creates the app_settings singleton row,
            # which its one-time migrations need in order to record that they ran.
            # Don't reach for AppSettings.get() before it: that SELECTs every
            # ORM-mapped column and raises "no such column" on upgrades where the
            # newest ones haven't been added yet.
            ensure_runtime_schema(fresh_install=fresh_install)
            from .models import Feed
            from .xml_cache import migrate_to_single_playlists
            try:
                migrate_to_single_playlists(slug for (slug,) in db.session.query(Feed.slug).all())
            except OSError:
                app.logger.exception('[artifacts] could not move the playlist cache to one playlist per feed')
        write_timezone_cache(AppSettings.get().timezone_name)

    from . import admin_auth
    admin_auth.register(app)

    from .routes.output import output_bp
    from .routes.api_sources import sources_bp
    from .routes.api_custom_channels import custom_channels_bp
    from .routes.api_playlists import playlists_bp
    from .routes.api_channels import channels_bp
    from .routes.api_playback import playback_bp
    from .routes.api_gracenote import gracenote_bp
    from .routes.api_system import system_bp
    from .routes.api_settings import settings_bp
    from .routes.api_duplicates import duplicates_bp
    from .routes.api_dvr import dvr_bp
    from .routes.api_tve import tve_bp
    from .routes.feeds_api import feeds_api_bp
    from .routes.admin import admin_bp
    from .routes.play import play_bp
    from .routes.images import images_bp
    from .routes.external_player import external_player_bp
    from .routes.capture import capture_bp
    from .routes.charon import charon_bp
    from .routes.vodchannel import vodchannel_bp

    app.register_blueprint(output_bp)
    # Split out of a single 6,000+ line api.py (2026-08-25) into per-domain
    # blueprints, all still mounted at /api so routes/endpoints are unchanged.
    app.register_blueprint(sources_bp, url_prefix='/api')
    app.register_blueprint(custom_channels_bp, url_prefix='/api')
    app.register_blueprint(playlists_bp, url_prefix='/api')
    app.register_blueprint(channels_bp, url_prefix='/api')
    app.register_blueprint(playback_bp, url_prefix='/api')
    app.register_blueprint(external_player_bp, url_prefix='/api/external-player/v1')
    app.register_blueprint(gracenote_bp, url_prefix='/api')
    app.register_blueprint(system_bp, url_prefix='/api')
    app.register_blueprint(settings_bp, url_prefix='/api')
    app.register_blueprint(duplicates_bp, url_prefix='/api')
    app.register_blueprint(dvr_bp, url_prefix='/api')
    app.register_blueprint(tve_bp, url_prefix='/api')
    app.register_blueprint(feeds_api_bp, url_prefix='/api/feeds')
    app.register_blueprint(admin_bp, url_prefix='/admin')
    app.register_blueprint(play_bp)   # /play/<source>/<id>.m3u8
    app.register_blueprint(images_bp) # /images/proxy
    app.register_blueprint(capture_bp) # built-in capture add-on: /m3u/capture, /play/capture, /api/capture
    app.register_blueprint(charon_bp)  # Charon bridge method: /m3u/charon, /play/charon, /api/charon
    app.register_blueprint(vodchannel_bp)  # VOD-to-live stitched channels: /vodchannel/<ch>.m3u8, .m3u

    from flask import redirect, url_for

    @app.route('/')
    def root():
        return redirect(url_for('admin.dashboard'))

    return app
