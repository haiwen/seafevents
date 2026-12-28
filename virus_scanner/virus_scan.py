# -*- coding: utf-8 -*-
import json
import os
import posixpath
import tempfile
import subprocess
import shlex
from datetime import datetime, timezone

from seafobj import commit_mgr, fs_mgr, block_mgr
from seaserv import seafile_api

from .db_oper import DBOper
from .commit_differ import CommitDiffer
from .thread_pool import ThreadPool
from .scan_settings import logger
from seafevents.utils import get_python_executable
from seafevents.app.config import SEAHUB_DIR


class ScanTask(object):
    def __init__(self, repo_id, head_commit_id, scan_commit_id):
        self.repo_id = repo_id
        self.head_commit_id = head_commit_id
        self.scan_commit_id = scan_commit_id


class VirusScan(object):
    def __init__(self, settings):
        self.settings = settings
        self.db_oper = DBOper(settings)

    def start(self):
        repo_list = self.db_oper.get_repo_list()
        if repo_list is None:
            logger.debug("No repo, skip virus scan.")
            return

        pending_repos = set()
        if getattr(self.settings, 'auto_delete', False):
            pending_repos = self.db_oper.get_repos_with_unhandled_virus_files() or set()

        thread_pool = ThreadPool(self.scan_virus, self.settings.threads)
        thread_pool.start()

        for row in repo_list:
            repo_id, head_commit_id, scan_commit_id = row

            if head_commit_id == scan_commit_id and repo_id not in pending_repos:
                logger.debug('No change occur for repo %.8s, skip virus scan.', repo_id)
                continue

            thread_pool.put_task(ScanTask(repo_id, head_commit_id, scan_commit_id))

        thread_pool.join()

    def scan_virus(self, scan_task):
        try:
            auto_delete = getattr(self.settings, 'auto_delete', False)
            if scan_task.head_commit_id == scan_task.scan_commit_id:
                if auto_delete:
                    self._process_pending_auto_deletes(scan_task.repo_id)
                return

            sroot_id = None
            hroot_id = None

            if scan_task.scan_commit_id:
                sroot_id = commit_mgr.get_commit_root_id(scan_task.repo_id, 1,
                                                         scan_task.scan_commit_id)
            if scan_task.head_commit_id:
                hroot_id = commit_mgr.get_commit_root_id(scan_task.repo_id, 1,
                                                         scan_task.head_commit_id)

            differ = CommitDiffer(scan_task.repo_id, 1, sroot_id, hroot_id)
            scan_files = differ.diff()

            repo = seafile_api.get_repo(scan_task.repo_id)
            scan_commit = None
            head_commit = None
            if scan_task.scan_commit_id:
                scan_commit = seafile_api.get_commit(
                    repo.id, repo.version, scan_task.scan_commit_id)
            if scan_task.head_commit_id:
                head_commit = seafile_api.get_commit(
                    repo.id, repo.version, scan_task.head_commit_id)

            scan_file_keys = {(fpath, fid) for fpath, fid, _ in scan_files}

            known_virus_records = []
            known_virus_keys = set()
            if scan_commit and head_commit:
                start_time = datetime.fromtimestamp(
                    scan_commit.ctime, timezone.utc).replace(tzinfo=None)
                end_time = datetime.fromtimestamp(
                    head_commit.ctime, timezone.utc).replace(tzinfo=None)
                deleted_virus_files = self.db_oper.get_deleted_virus_files(
                    scan_task.repo_id, start_time, end_time) or []

                for fpath, fid, virus_signature in deleted_virus_files:
                    key = (fpath, fid)
                    if key in scan_file_keys or key in known_virus_keys:
                        continue

                    current_file_id = seafile_api.get_file_id_by_commit_and_path(
                        repo.id, scan_task.head_commit_id, fpath)
                    if current_file_id != fid:
                        continue

                    known_virus_keys.add(key)
                    known_virus_records.append((
                        scan_task.repo_id,
                        scan_task.head_commit_id,
                        fpath,
                        fid,
                        virus_signature,
                    ))

            if not scan_files and not known_virus_records:
                logger.debug('No change occur for repo %.8s, skip virus scan.', scan_task.repo_id)
                if auto_delete:
                    self._process_pending_auto_deletes(scan_task.repo_id)
                self.db_oper.update_vscan_record(scan_task.repo_id, scan_task.head_commit_id)
                return

            logger.info('Start to scan virus for repo %.8s.', scan_task.repo_id)

            vnum = len(known_virus_records)
            nvnum = 0
            nfailed = 0
            new_vrecords = []
            attempted_vids = set()
            persist_failed = False

            for record in known_virus_records:
                if not self._handle_detected_virus(
                        record, new_vrecords, attempted_vids, confirm_virus=True):
                    persist_failed = True

            for scan_file in scan_files:
                fpath, fid, fsize = scan_file
                if not self.should_scan_file(fpath, fsize):
                    continue

                status_code, virus_signature = self.scan_file_virus(scan_task.repo_id, fid, fpath)

                if status_code == 0:
                    logger.debug('File %s virus scan by %s: OK.', fpath, self.settings.scan_cmd)
                    nvnum += 1
                elif status_code == 1:
                    logger.info('File %s virus scan by %s: Found virus.', fpath, self.settings.scan_cmd)
                    vnum += 1
                    record = (scan_task.repo_id, scan_task.head_commit_id,
                              fpath, fid, virus_signature)
                    if not self._handle_detected_virus(record, new_vrecords, attempted_vids):
                        persist_failed = True
                else:
                    logger.debug('File %s virus scan by %s: Failed.', fpath, self.settings.scan_cmd)
                    nfailed += 1

            if auto_delete:
                self._process_pending_auto_deletes(scan_task.repo_id, exclude_vids=attempted_vids)
            if new_vrecords and self.settings.enable_send_mail:
                self.send_email(new_vrecords)
            if nfailed == 0 and not persist_failed:
                self.db_oper.update_vscan_record(scan_task.repo_id, scan_task.head_commit_id)

            logger.info('Virus scan for repo %.8s finished: %d virus, %d non virus, %d failed.',
                        scan_task.repo_id, vnum, nvnum, nfailed)

        except Exception as e:
            logger.warning('Failed to scan virus for repo %.8s: %s.', scan_task.repo_id, e)

    def _handle_detected_virus(self, record, new_vrecords, attempted_vids, confirm_virus=False):
        ret, saved = self.db_oper.save_virus_records([record])
        if ret != 0 or not saved:
            return False

        item = saved[0]
        if item.created:
            new_vrecords.append(record)
        if getattr(self.settings, 'auto_delete', False) and not item.has_deleted and not item.has_ignored:
            attempted_vids.add(item.vid)
            self._auto_delete_and_mark(
                item.vid, item.repo_id, item.file_path, item.file_id,
                confirm_virus=confirm_virus)
        return True

    def _process_pending_auto_deletes(self, repo_id, exclude_vids=None):
        pending = self.db_oper.get_unhandled_virus_files(repo_id)
        if not pending:
            return

        exclude_vids = exclude_vids or set()
        for vid, pending_repo_id, fpath, fid in pending:
            if vid not in exclude_vids:
                self._auto_delete_and_mark(
                    vid, pending_repo_id, fpath, fid, confirm_virus=True)

    def _auto_delete_and_mark(self, vid, repo_id, fpath, fid, confirm_virus=False):
        should_mark_deleted, deleted_at = self._auto_delete_virus_file(
            repo_id, fpath, fid, confirm_virus=confirm_virus)
        if should_mark_deleted and self.db_oper.mark_virus_file_deleted(vid, deleted_at) != 0:
            logger.warning('Failed to mark virus file %s in repo %.8s as deleted (vid %s).',
                           fpath, repo_id, vid)

    def _auto_delete_virus_file(self, repo_id, fpath, fid, confirm_virus=False):
        try:
            current_file_id = seafile_api.get_file_id_by_path(repo_id, fpath)
        except Exception as e:
            logger.warning('Failed to check virus file %s in repo %.8s: %s.', fpath, repo_id, e)
            return False, None

        if current_file_id == fid and confirm_virus:
            status_code, _ = self.scan_file_virus(repo_id, fid, fpath)
            if status_code != 1:
                if status_code == 0:
                    logger.info(
                        'Pending virus file %s in repo %.8s is no longer detected as virus; '
                        'skipping auto-delete.', fpath, repo_id)
                else:
                    logger.warning(
                        'Failed to re-verify pending virus file %s in repo %.8s before auto-delete.',
                        fpath, repo_id)
                return False, None

            try:
                current_file_id = seafile_api.get_file_id_by_path(repo_id, fpath)
            except Exception as e:
                logger.warning('Failed to re-check virus file %s in repo %.8s: %s.', fpath, repo_id, e)
                return False, None

        if current_file_id is None:
            logger.info('Virus file %s in repo %.8s is already removed.', fpath, repo_id)
        elif current_file_id != fid:
            logger.info('Virus file %s in repo %.8s has been replaced.', fpath, repo_id)
        else:
            parent_dir = posixpath.dirname(fpath) or '/'
            filename = posixpath.basename(fpath)
            try:
                ret = seafile_api.del_file(repo_id, parent_dir, json.dumps([filename]), 'seafevents')
            except Exception as e:
                logger.warning('Failed to auto-delete virus file %s in repo %.8s: %s.', fpath, repo_id, e)
                return False, None
            if ret is not None and ret != 0:
                logger.warning('Failed to auto-delete virus file %s in repo %.8s: %s.', fpath, repo_id, ret)
                return False, None
            logger.info('Auto-deleted virus file %s in repo %.8s.', fpath, repo_id)

        return True, datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)

    def scan_file_virus(self, repo_id, file_id, file_path):
        tfd, tpath = tempfile.mkstemp()
        try:
            seafile = fs_mgr.load_seafile(repo_id, 1, file_id)
            for blk_id in seafile.blocks:
                os.write(tfd, block_mgr.load_block(repo_id, 1, blk_id))

            log_dir = os.path.join(os.environ.get('SEAFEVENTS_LOG_DIR', ''))
            logfile = os.path.join(log_dir, 'virus_scan.log')
            scan_cmd = shlex.split(self.settings.scan_cmd) + [tpath]
            with open(logfile, 'a') as fp:
                completed = subprocess.run(scan_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                output = completed.stdout.decode('utf-8', errors='replace')
                if output:
                    fp.write(output)

            return self.parse_scan_result(completed.returncode, output)

        except Exception as e:
            logger.warning('Virus scan for file %s encounter error: %s.', file_path, e)
            return -1, None
        finally:
            if tfd > 0:
                os.close(tfd)
                os.unlink(tpath)

    def send_email(self, vrecords):
        args = ["%s:%s" % (e[0], e[2]) for e in vrecords]
        cmd = [
            get_python_executable(),
            os.path.join(SEAHUB_DIR, 'manage.py'),
            'notify_admins_on_virus',
        ] + args
        subprocess.Popen(cmd, cwd=SEAHUB_DIR)

    def parse_scan_result(self, ret_code, output=''):
        rcode_str = str(ret_code)

        for code in self.settings.nonvir_codes:
            if rcode_str == code:
                return 0, None

        for code in self.settings.vir_codes:
            if rcode_str == code:
                return 1, self.extract_virus_signature(output)

        return -1, None

    def extract_virus_signature(self, output):
        if not output:
            return None

        for line in output.splitlines():
            if ' FOUND' not in line:
                continue

            signature = line.rsplit(' FOUND', 1)[0].rsplit(': ', 1)[-1].strip()
            if signature:
                return signature

        return None

    def should_scan_file(self, fpath, fsize):
        if fsize >= self.settings.scan_size_limit << 20:
            logger.debug('File %s size exceed %sM, skip virus scan.' % (fpath, self.settings.scan_size_limit))
            return False

        ext = os.path.splitext(fpath)[1].lower()
        if ext in self.settings.scan_skip_ext:
            logger.debug('File %s type in scan skip list, skip virus scan.' % fpath)
            return False

        return True
