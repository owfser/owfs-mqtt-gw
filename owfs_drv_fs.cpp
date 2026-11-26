//
// owfs<->mqtt gateway/mapper/translator
// generic filesystem handling
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <chrono>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <dirent.h>
#include <fcntl.h>
#include <fnmatch.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>

using namespace std;

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "owfs_drv_cfg.h"
#include "mqtt_iface.h"
#include "owfs_drv.h"
#include "owfs_drv_fs.h"

USED static char s_RCSVersion[] = "$Id: owfs_drv_fs.cpp 579 2026-11-22 16:29:10Z maxwolf $";


//
// Create a directory with its parents (the way "mkdir -p" does it); returns 0 or negative errno
//
static int MakePath(const string &path) {
	size_t pos = 0;
	do {
		pos = path.find('/', pos + 1);
		string part = path.substr(0, pos);
		if ((mkdir(part.c_str(), 0755) < 0) && (errno != EEXIST)) {
			return -errno;
		}
	} while (pos != string::npos);
	struct stat st;
	if (stat(path.c_str(), &st) < 0) {
		return -errno;
	}
	return S_ISDIR(st.st_mode) ? 0 : -ENOTDIR; // EEXIST of mkdir is not enough: something else may have this name
}

bool OWFSDriverFS::CreatesControls() const {
	return m_drvCfg.IsCreatePath();
}

int OWFSDriverFS::Init() {
	if (CreatesControls()) {
		const string &base = m_drvCfg.GetBasePath();
		DIR *dir = opendir(base.c_str());
		if (dir == NULL) {
			int rc = -errno;
			syslog(LOG_INFO, "Base path [%s] is not accessible (%d): %s - creating it", base.c_str(), rc, ErrorText(rc));
			if ((rc = MakePath(base)) == 0) {
				if ((dir = opendir(base.c_str())) == NULL) {
					rc = -errno;
				}
			}
			if (dir == NULL) {
				syslog(LOG_ERR, "Unable to create base path [%s] (%d): %s", base.c_str(), rc, ErrorText(rc));
				return -1;
			}
			syslog(LOG_NOTICE, "Base path [%s] created", base.c_str());
		}
		closedir(dir);
		// devices given by name are processed by every scan even without their directories (see ScanBasePath())
		for (auto &id : m_drvCfg.GetExplicitDevices()) {
			if (fnmatch(m_drvCfg.GetScanMask().c_str(), id.c_str(), 0) == 0) {
				syslog(LOG_INFO, "Device [%s] is given by name: every scan processes it even without its directory in [%s]", id.c_str(), base.c_str());
			} else {
				syslog(LOG_WARNING, "Device id [%s] does not match scan_mask [%s]: it is used as a template only, no device is created for it",
						id.c_str(), m_drvCfg.GetScanMask().c_str());
			}
		}
	}
	DBGLOG0(LOG_DEBUG, "OWFSDriverFS initialized ok");
	return 1;
}


int OWFSDriverFS::OpenForWrite(const char *fname, int flags, int logLevel) {
	int fd = open(fname, O_WRONLY | flags);
	if ((fd >= 0) || (errno != ENOENT) || !CreatesControls()) {
		return fd;
	}
	// there is no file: create it, with the directory of the device if there is none
	string dir(fname);
	size_t pos = dir.find_last_of('/');
	if ((pos != string::npos) && (pos > 0)) {
		dir.erase(pos);
		struct stat st;
		if (stat(dir.c_str(), &st) < 0) {
			int rc = MakePath(dir);
			if (rc < 0) {
				// the attempt is repeated by every scan while the device can not be verified: only the caller knows
				// whether the failure has been logged already
				syslog(logLevel, "Unable to create directory [%s] (%d): %s", dir.c_str(), rc, ErrorText(rc));
				errno = -rc;
				return -1;
			}
			syslog(LOG_NOTICE, "Directory [%s] created", dir.c_str());
		}
	}
	fd = open(fname, O_WRONLY | O_CREAT | flags, 0644);
	if (fd >= 0) {
		syslog(LOG_NOTICE, "Control file [%s] created", fname);
	}
	return fd;
}


//
// A control is a file: every attempt opens and closes it, error codes are negative errno values.
// With "create_path" the check of write access creates a missing file (it stays empty till the first write)
//
int OWFSDriverFS::AccessOnce(const char *fname, bool forWrite, int logLevel) {
	int fd = forWrite ? OpenForWrite(fname, 0, logLevel) : open(fname, O_RDONLY);
	if (fd < 0) {
		return -errno;
	}
	close(fd);
	return 0;
}


int OWFSDriverFS::ReadOnce(const char *fname, char *buf, size_t bufLen) {
	int fd = open(fname, O_RDONLY);
	if (fd < 0) {
		return -errno;
	}
	ssize_t l = read(fd, buf, bufLen);
	int rc = (l < 0) ? -errno : (int)l;
	close(fd);
	return rc;
}


//
// The file is truncated the way "echo value > file" does it: a shorter value does not leave the tail of the previous one.
// With "create_path" a missing file is created
//
int OWFSDriverFS::WriteOnce(const char *fname, const char *val, size_t len, int logLevel) {
	int fd = OpenForWrite(fname, O_TRUNC, logLevel);
	if (fd < 0) {
		return -errno;
	}
	ssize_t l = write(fd, val, len);
	int rc = (l < 0) ? -errno : (((size_t)l != len) ? -EIO : 0);
	if ((close(fd) < 0) && (rc == 0)) { // a write error can be reported by close
		rc = -errno;
	}
	return rc;
}


//
// Every subdirectory of base path is a device candidate. Some file systems do not report the type of an entry:
// it is taken from the entry itself then (links are not followed, as they are not followed for a reported type).
// The devices given by name in the configuration which have no directories are processed by OWFSDriver::Rescan():
// with "create_path" the check of write access to their controls creates the files and the directory
//
int OWFSDriverFS::ScanBasePath() {
	const string &base = m_drvCfg.GetBasePath();
	DIR *dir;
	struct dirent *ent;
	DBGLOG(LOG_DEBUG, "Scanning [%s]...", base.c_str());
	if ((dir = opendir(base.c_str())) == NULL) {
		int rc = -errno;
		syslog(LOG_ERR, "Error accessing base path [%s] (%d): %s", base.c_str(), rc, ErrorText(rc));
		return rc;
	}
	while ((ent = readdir(dir)) != NULL) {
		DBGLOG(LOG_DEBUG, "Read entry [%s][%04x]", ent->d_name, ent->d_type);
		if ((ent->d_type == DT_UNKNOWN) || (ent->d_type == DT_LNK)) {
			struct stat st;
			if (fstatat(dirfd(dir), ent->d_name, &st, 0) < 0) {
				syslog(LOG_ERR, "Unable to get type of entry [%s] (%d): %s", ent->d_name, -errno, strerror(errno));
				continue;
			}
			if (!S_ISDIR(st.st_mode)) {
				continue;
			}
		} else if (ent->d_type != DT_DIR) {
			continue;
		}
		if ((strcmp(ent->d_name, ".") != 0) && (strcmp(ent->d_name, ".."))) {
			ProcessDirEntry(ent->d_name);
		}
	}
	closedir(dir);
	return 0;
}


const char *OWFSDriverFS::ErrorText(int rc) {
	return (rc < 0) ? strerror(-rc) : "no data";
}

