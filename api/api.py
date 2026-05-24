import argparse
import logging
import os
import sys
from math import ceil
from flask import Flask, jsonify, request
from flask_jwt_extended import JWTManager, create_access_token, jwt_required, get_jwt_identity
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

logger = logging.getLogger('api')

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument('--pg-url', required=True)
    p.add_argument('--mysql-url', required=True)
    p.add_argument('--secret-key', required=True)
    p.add_argument('--port', default=5000, type=int)
    return p.parse_args()

def create_app(pg_url, mysql_url, secret_key):
    app = Flask(__name__)
    app.config['JWT_SECRET_KEY'] = secret_key
    JWTManager(app)
    pg_engine    = create_engine(pg_url,    pool_pre_ping=True)
    mysql_engine = create_engine(mysql_url, pool_pre_ping=True)
    PgSession    = sessionmaker(bind=pg_engine)
    MysqlSession = sessionmaker(bind=mysql_engine)
    USERS = {'admin': 'admin2024', 'viewer': 'viewer2024'}

    def paginate(session, query, params, page, per_page):
        total = session.execute(text('SELECT COUNT(*) FROM (' + query + ') s'), params).scalar()
        rows  = session.execute(
            text(query + ' LIMIT :limit OFFSET :offset'),
            dict(list(params.items()) + [('limit', per_page), ('offset', (page-1)*per_page)])
        ).mappings().all()
        return {
            'data': [dict(r) for r in rows],
            'pagination': {'page': page, 'per_page': per_page, 'total_rows': total,
                'total_pages': int(ceil(float(total) / per_page)) if per_page else 1}
        }

    @app.route('/auth/login', methods=['POST'])
    def login():
        body     = request.get_json(silent=True) or {}
        username = body.get('username', '')
        password = body.get('password', '')
        if USERS.get(username) != password:
            return jsonify({'error': 'Identifiants invalides'}), 401
        token = create_access_token(identity=username)
        logger.info('Login OK : ' + username)
        return jsonify({'access_token': token, 'token_type': 'Bearer'}), 200

    @app.route('/api/v1/frequentation', methods=['GET'])
    @jwt_required()
    def get_frequentation():
        page     = request.args.get('page', 1, type=int)
        per_page = min(request.args.get('per_page', 20, type=int), 100)
        ligne    = request.args.get('ligne')
        annee    = request.args.get('annee', type=int)
        conds  = ['1=1']
        params = {}
        if ligne: conds.append('ligne = :ligne'); params['ligne'] = ligne
        if annee: conds.append('annee = :annee'); params['annee'] = annee
        query = 'SELECT * FROM dm_frequentation_gare WHERE ' + ' AND '.join(conds) + ' ORDER BY total_validations_mois DESC'
        try:
            db     = PgSession()
            result = paginate(db, query, params, page, per_page)
            db.close()
            return jsonify(result), 200
        except Exception as e:
            logger.error('Erreur : ' + str(e))
            return jsonify({'error': 'Erreur serveur'}), 500

    @app.route('/api/v1/performance-reseau', methods=['GET'])
    @jwt_required()
    def get_performance():
        page     = request.args.get('page', 1, type=int)
        per_page = min(request.args.get('per_page', 20, type=int), 100)
        conds  = ['1=1']
        params = {}
        query = 'SELECT * FROM dm_performance_reseau WHERE ' + ' AND '.join(conds) + ' ORDER BY annee DESC, mois DESC'
        try:
            db     = PgSession()
            result = paginate(db, query, params, page, per_page)
            db.close()
            return jsonify(result), 200
        except Exception as e:
            logger.error('Erreur : ' + str(e))
            return jsonify({'error': 'Erreur serveur'}), 500

    @app.route('/api/v1/prediction-retard', methods=['GET'])
    @jwt_required()
    def get_prediction():
        page     = request.args.get('page', 1, type=int)
        per_page = min(request.args.get('per_page', 20, type=int), 100)
        conds  = ['1=1']
        params = {}
        query = 'SELECT * FROM dm_prediction_retard WHERE ' + ' AND '.join(conds) + ' ORDER BY annee DESC, mois DESC'
        try:
            db     = MysqlSession()
            result = paginate(db, query, params, page, per_page)
            db.close()
            return jsonify(result), 200
        except Exception as e:
            logger.error('Erreur : ' + str(e))
            return jsonify({'error': 'Erreur serveur'}), 500

    @app.route('/api/v1/stats/summary', methods=['GET'])
    @jwt_required()
    def get_summary():
        try:
            pg    = PgSession()
            mysql = MysqlSession()
            data  = {
                'total_validations': pg.execute(text('SELECT COALESCE(SUM(total_validations_mois),0) FROM dm_frequentation_gare')).scalar(),
                'nb_gares':          pg.execute(text('SELECT COUNT(DISTINCT code_gare) FROM dm_frequentation_gare')).scalar(),
                'nb_lignes':         pg.execute(text('SELECT COUNT(DISTINCT ligne) FROM dm_performance_reseau')).scalar(),
                'nb_predictions':    mysql.execute(text('SELECT COUNT(*) FROM dm_prediction_retard')).scalar()
            }
            pg.close()
            mysql.close()
            return jsonify({'data': data}), 200
        except Exception as e:
            return jsonify({'error': str(e)}), 500

    @app.route('/health', methods=['GET'])
    def health():
        return jsonify({'status': 'ok', 'service': 'IDF Transport API'}), 200

    return app

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(message)s',
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler('logs/api.txt')])
    args = parse_args()
    app  = create_app(pg_url=args.pg_url, mysql_url=args.mysql_url, secret_key=args.secret_key)
    logger.info('API demarree sur le port ' + str(args.port))
    app.run(host='0.0.0.0', port=args.port, debug=False)