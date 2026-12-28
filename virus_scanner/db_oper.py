# coding: utf-8
from collections import namedtuple
from datetime import datetime, timezone

from sqlalchemy import or_, and_, select, update

from .models import VirusScanRecord, VirusFile
from .scan_settings import logger
from seafevents.db import SeafBase


SavedVirusRecord = namedtuple('SavedVirusRecord', (
    'vid', 'repo_id', 'commit_id', 'file_path', 'file_id', 'virus_signature',
    'created', 'has_deleted', 'has_ignored',
))


class DBOper(object):
    def __init__(self, settings):
        self.edb_session = settings.session_cls
        self.seafdb_session = settings.seaf_session_cls

    def get_repo_list(self):
        session = self.seafdb_session()
        repo_list = []
        try:
            repo = SeafBase.classes.Repo
            branch = SeafBase.classes.Branch
            virtual_repo = SeafBase.classes.VirtualRepo

            # select r.repo_id, b.commit_id from Repo r, Branch b
            # where r.repo_id = b.repo_id and b.name = "master"
            # and r.repo_id not in (select repo_id from VirtualRepo)
            stmt = select(repo.repo_id, branch.commit_id).where(
                repo.repo_id == branch.repo_id, branch.name == 'master',
                repo.repo_id.not_in(select(virtual_repo.repo_id)))

            rows = session.execute(stmt).unique().all()
            for row in rows:
                repo_id, commit_id = row
                scan_commit_id = self.get_scan_commit_id(repo_id)
                repo_list.append((repo_id, commit_id, scan_commit_id))
        except Exception as e:
            logger.error('Failed to fetch repo list from db: %s.', e)
            repo_list = None
        finally:
            session.close()

        return repo_list

    def get_scan_commit_id(self, repo_id):
        session = self.edb_session()
        try:
            stmt = select(VirusScanRecord).where(VirusScanRecord.repo_id == repo_id).limit(1)
            r = session.scalars(stmt).first()
            scan_commit_id = r.scan_commit_id if r else None
            return scan_commit_id
        except Exception as e:
            logger.error(e)
        finally:
            session.close()

    def update_vscan_record(self, repo_id, scan_commit_id):
        session = self.edb_session()
        try:
            stmt = select(VirusScanRecord).where(VirusScanRecord.repo_id == repo_id).limit(1)
            r = session.scalars(stmt).first()
            if not r:
                vrecord = VirusScanRecord(repo_id, scan_commit_id)
                session.add(vrecord)
            else:
                stmt = update(VirusScanRecord).where(VirusScanRecord.repo_id == repo_id).\
                    values(scan_commit_id=scan_commit_id)
                session.execute(stmt)

            session.commit()
        except Exception as e:
            logger.warning('Failed to update virus scan record from db: %s.', e)
        finally:
            session.close()

    def add_virus_record(self, records):
        ret, _ = self.save_virus_records(records)
        return ret

    def save_virus_records(self, records):
        session = self.edb_session()
        try:
            saved_items = []
            for repo_id, commit_id, file_path, file_id, virus_signature in records:
                stmt = select(VirusFile).where(
                    VirusFile.repo_id == repo_id,
                    VirusFile.file_path == file_path,
                    VirusFile.file_id == file_id,
                    or_(VirusFile.commit_id == commit_id, VirusFile.has_deleted == 0),
                ).order_by(VirusFile.vid.desc()).limit(1)
                virus_file = session.scalars(stmt).first()
                created = virus_file is None
                if created:
                    virus_file = VirusFile(
                        repo_id=repo_id,
                        commit_id=commit_id,
                        file_path=file_path,
                        file_id=file_id,
                        has_deleted=False,
                        has_ignored=False,
                        virus_signature=virus_signature,
                        deleted_at=None,
                    )
                    session.add(virus_file)
                    session.flush()

                saved_items.append(SavedVirusRecord(
                    virus_file.vid, virus_file.repo_id, virus_file.commit_id,
                    virus_file.file_path, virus_file.file_id, virus_file.virus_signature,
                    created, bool(virus_file.has_deleted), bool(virus_file.has_ignored),
                ))
            session.commit()
            return 0, saved_items
        except Exception as e:
            session.rollback()
            logger.warning('Failed to save virus records to db: %s.', e)
            return -1, []
        finally:
            session.close()

    def mark_virus_file_deleted(self, vid, deleted_at=None):
        session = self.edb_session()
        try:
            return delete_virus_file(session, vid, deleted_at=deleted_at)
        finally:
            session.close()

    def get_unhandled_virus_files(self, repo_id):
        session = self.edb_session()
        try:
            stmt = select(
                VirusFile.vid, VirusFile.repo_id, VirusFile.file_path, VirusFile.file_id,
            ).where(
                VirusFile.repo_id == repo_id,
                VirusFile.has_deleted == 0,
                VirusFile.has_ignored == 0,
                VirusFile.file_id.is_not(None),
            ).order_by(VirusFile.vid.asc())
            return list(session.execute(stmt).all())
        except Exception as e:
            logger.warning('Failed to get unhandled virus files from db: %s.', e)
            return None
        finally:
            session.close()

    def get_repos_with_unhandled_virus_files(self):
        session = self.edb_session()
        try:
            stmt = select(VirusFile.repo_id).where(
                VirusFile.has_deleted == 0,
                VirusFile.has_ignored == 0,
                VirusFile.file_id.is_not(None),
            ).distinct()
            return set(session.scalars(stmt).all())
        except Exception as e:
            logger.warning('Failed to get repos with unhandled virus files from db: %s.', e)
            return set()
        finally:
            session.close()

    def get_deleted_virus_files(self, repo_id, start_time, end_time):
        session = self.edb_session()
        try:
            stmt = select(
                VirusFile.file_path,
                VirusFile.file_id,
                VirusFile.virus_signature,
            ).where(
                VirusFile.repo_id == repo_id,
                VirusFile.has_deleted == 1,
                VirusFile.file_id.is_not(None),
                VirusFile.deleted_at.is_not(None),
                VirusFile.deleted_at.between(start_time, end_time),
            ).order_by(VirusFile.deleted_at.desc())
            return list(session.execute(stmt).all())
        except Exception as e:
            logger.warning('Failed to get deleted virus files from db: %s.', e)
            return None
        finally:
            session.close()


def get_virus_files(session, repo_id, has_handled, start, limit):
    if start < 0:
        logger.error('start must be non-negative')
        raise RuntimeError('start must be non-negative')

    if limit <= 0:
        logger.error('limit must be positive')
        raise RuntimeError('limit must be positive')

    if has_handled not in (True, False, None):
        logger.error('has_handled must be True or False or None')
        raise RuntimeError('has_handled must be True or False or None')

    try:
        stmt = select(VirusFile)
        if repo_id:
            stmt = stmt.where(VirusFile.repo_id == repo_id)
        if has_handled is not None:
            if has_handled:
                stmt = stmt.where(or_(VirusFile.has_deleted == 1, VirusFile.has_ignored == 1))
            else:
                stmt = stmt.where(and_(VirusFile.has_deleted == 0, VirusFile.has_ignored == 0))
        stmt = stmt.slice(start, start+limit)
        return session.scalars(stmt).all()
    except Exception as e:
        logger.warning('Failed to get virus files from db: %s.', e)
        return None


def delete_virus_file(session, vid, deleted_at=None):
    try:
        if deleted_at is None:
            deleted_at = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        stmt = update(VirusFile).where(VirusFile.vid == vid).values(
            has_deleted=1,
            deleted_at=deleted_at,
        )
        session.execute(stmt)
        session.commit()
        return 0
    except Exception as e:
        logger.warning('Failed to delete virus file: %s.', e)
        return -1


def operate_virus_file(session, vid, ignore):
    try:
        stmt = update(VirusFile).where(VirusFile.vid == vid).values(has_ignored=ignore)
        session.execute(stmt)
        session.commit()
        return 0
    except Exception as e:
        logger.warning('Failed to operate virus file: %s.', e)
        return -1


def get_virus_file_by_vid(session, vid):
    try:
        stmt = select(VirusFile).where(VirusFile.vid == vid).limit(1)
        return session.scalars(stmt).first()
    except Exception as e:
        logger.warning('Failed to get virus file by vid: %s.', e)
        return None
