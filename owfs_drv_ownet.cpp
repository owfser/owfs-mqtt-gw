//
// owfs<->mqtt gateway/mapper/translator
// owfs filesystem handling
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
#include <fcntl.h>
#include <unistd.h>
#include <dlfcn.h>

using namespace std;

#include <ownetapi.h>

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "owfs_drv_cfg.h"
#include "mqtt_iface.h"
#include "owfs_drv.h"
#include "owfs_drv_ownet.h"

USED static char s_RCSVersion[] = "$Id: owfs_drv_ownet.cpp 576 2026-11-21 19:05:23Z maxwolf $";

// minimum minimorum of OWNET calls
OWNET_HANDLE (*OWNET_init_p)(const char *owserver_tcp_address_and_port) = NULL;
int (*OWNET_dirprocess_p)(OWNET_HANDLE h, const char *onewire_path, void (*dirfunc) (void *passed_on_value, const char *directory_element), void *passed_on_value) = NULL;
int (*OWNET_present_p)(OWNET_HANDLE h, const char *onewire_path) = NULL;
int (*OWNET_lread_p)(OWNET_HANDLE h, const char *onewire_path, char *return_string, size_t size, off_t offset) = NULL;
int (*OWNET_lwrite_p)(OWNET_HANDLE h, const char *onewire_path, const char *value_string, size_t size, off_t offset) = NULL;
void (*OWNET_close_p)(OWNET_HANDLE h) = NULL;
void (*OWNET_finish_p)(void) = NULL;

// number of live driver objects: they all share the library, its function pointers and its list of connections
static int OwnetInstances = 0;
static const char *MainLibName = "libownet-3.2.so.4";
static const char *DefaultLibName = "libownet.so";

//
// Description of a failed OWNET_ call.
// libownet has no error description call and does not set errno: a failure is reported
// by a negative errno-style return code. Two special cases:
//   -1 is a generic failure reply of owserver (e.g. for a path it can not resolve), not -EPERM
//   OWNET_present returns 1 when the exchange with owserver has failed
//
static const char *OwnetErrStr(int rc) {
	if (rc >= 0) {
		return "no data from owserver";
	}
	if (rc == -1) {
		return "request rejected by owserver";
	}
	return strerror(-rc);
}


OWFSDriverOWNET::OWFSDriverOWNET(const char *ownetlibname, class DrvConfig& c, MQTTConnector &mqttcli, int pollIntervalMs) : OWFSDriver(c, mqttcli, pollIntervalMs) {
	m_ownetH = -1;
	m_ownetLibName = ownetlibname;
	++OwnetInstances;
}


OWFSDriverOWNET::~OWFSDriverOWNET() {
	// close the connection of this instance only; there is none unless Init() has succeeded
	if ((m_ownetH >= 0) && OWNET_close_p) {
		OWNET_close_p(m_ownetH);
		m_ownetH = -1;
	}
	// OWNET_finish closes the connections of every instance and frees the library data,
	// so it is left to the last instance
	if ((--OwnetInstances == 0) && OWNET_finish_p) {
		OWNET_finish_p();
	}
}

int OWFSDriverOWNET::Init() {
	const char *ownetLibName = NULL;
	if (OWNET_init_p == NULL) {
		DBGLOG0(LOG_DEBUG, "Trying to setup libownet functions");
		if (m_ownetLibName) {
			ownetLibName = m_ownetLibName;
		} else {
			ownetLibName = MainLibName;
		}
    	void* owlib = dlopen(ownetLibName, RTLD_NOW);
        if (!owlib) {
        	if (m_ownetLibName == NULL) { // last resort to generic name
        		syslog(LOG_WARNING, "Unable to load %s library: %s, falling back to default name %s", ownetLibName, dlerror(), DefaultLibName);
        		ownetLibName = DefaultLibName;
        		owlib = dlopen(ownetLibName, RTLD_NOW);
            }
            if (!owlib) {
                syslog(LOG_ERR, "Unable to load %s library: %s", ownetLibName, dlerror());
                return -1;
            }
        }
        DBGLOG(LOG_DEBUG, "Library %s opened ok", ownetLibName);
    	const char *funame = "OWNET_init";
    	if ((OWNET_init_p = (OWNET_HANDLE (*)(const char *))dlsym(owlib, funame)) == NULL) {
    func_err_ret:
    		syslog(LOG_ERR, "Unable to get function %s from %s library: %s", funame, ownetLibName, dlerror());
    		OWNET_init_p = NULL;
    		OWNET_dirprocess_p = NULL;
    		OWNET_present_p = NULL;
    		OWNET_lread_p = NULL;
    		OWNET_lwrite_p = NULL;
    		OWNET_close_p = NULL;
    		OWNET_finish_p = NULL;
    		dlclose(owlib);
    		return -1;
    	}
    	funame = "OWNET_dirprocess"; if ((OWNET_dirprocess_p = (int (*)(OWNET_HANDLE, const char *, void (*) (void *, const char *), void *))dlsym(owlib, funame)) == NULL) goto func_err_ret;
    	funame = "OWNET_present"; if ((OWNET_present_p = (int (*)(OWNET_HANDLE, const char *))dlsym(owlib, funame)) == NULL) goto func_err_ret;
    	funame = "OWNET_lread"; if ((OWNET_lread_p = (int (*)(OWNET_HANDLE, const char *, char *, size_t, off_t))dlsym(owlib, funame)) == NULL) goto func_err_ret;
    	funame = "OWNET_lwrite"; if ((OWNET_lwrite_p = (int (*)(OWNET_HANDLE, const char *, const char *, size_t, off_t))dlsym(owlib, funame)) == NULL) goto func_err_ret;
    	funame = "OWNET_close"; if ((OWNET_close_p = (void (*)(OWNET_HANDLE))dlsym(owlib, funame)) == NULL) goto func_err_ret;
    	funame = "OWNET_finish"; if ((OWNET_finish_p = (void (*)(void))dlsym(owlib, funame)) == NULL) goto func_err_ret;
		DBGLOG(LOG_DEBUG, "All %s functions resolved ok", ownetLibName);
	}
   	if ((m_ownetH = OWNET_init_p(m_drvCfg.GetOWServer().c_str())) < 0) {
   		syslog(LOG_ERR, "Unable to init ownet with server %s (%d): %s", m_drvCfg.GetOWServer().c_str(), m_ownetH, OwnetErrStr(m_ownetH));
   		return -1;
   	}
	DBGLOG0(LOG_DEBUG, "OWFSDriverOWNET initialized ok");
    return 1;
}


//
// Single attempts are single OWNET_ calls. 0 is the only "present" answer of OWNET_present.
// The driver logs nothing about their failures itself, so logLevel is not used
//
int OWFSDriverOWNET::AccessOnce(const char *fname, bool forWrite, int logLevel) {
	return OWNET_present_p(m_ownetH, fname);
}


int OWFSDriverOWNET::ReadOnce(const char *fname, char *buf, size_t bufLen) {
	return OWNET_lread_p(m_ownetH, fname, buf, bufLen, 0);
}


int OWFSDriverOWNET::WriteOnce(const char *fname, const char *val, size_t len, int logLevel) {
	return OWNET_lwrite_p(m_ownetH, fname, val, len, 0);
}


static void DirScanProxy(void *passed_on_value, const char *directory_element) {
	OWFSDriverOWNET *thisptr = (OWFSDriverOWNET *)passed_on_value;
	thisptr->ProcessDirEntry(directory_element); // owserver provides entries as full paths
}


int OWFSDriverOWNET::ScanBasePath() {
	int rc = OWNET_dirprocess_p(m_ownetH, m_drvCfg.GetBasePath().c_str(), DirScanProxy, this);
	if (rc < 0) {
		syslog(LOG_ERR, "Error scanning base path [%s] (%d): %s", m_drvCfg.GetBasePath().c_str(), rc, OwnetErrStr(rc));
	}
	return rc;
}


const char *OWFSDriverOWNET::ErrorText(int rc) {
	return OwnetErrStr(rc);
}

