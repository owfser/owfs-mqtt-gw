//
// owfs<->mqtt gateway/mapper/translator
// Generic filesystem based owfs access
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include "owfs_drv.h"

class OWFSDriverFS : public OWFSDriver {
public:
	OWFSDriverFS(class DrvConfig& c, MQTTConnector &mqttcli, int pollIntervalMs = 3000) : OWFSDriver(c, mqttcli, pollIntervalMs)  { }
	virtual ~OWFSDriverFS() { }

	//
	// With "create_path" of the configuration base path is created if it is not accessible (-1 if it can not be created),
	// and the driver creates missing control files on write access (see OpenForWrite())
	//
	virtual int Init();

protected:
	virtual int AccessOnce(const char *fname, bool forWrite, int logLevel);
	virtual int ReadOnce(const char *fname, char *buf, size_t bufLen);
	virtual int WriteOnce(const char *fname, const char *val, size_t len, int logLevel);
	virtual int ScanBasePath();
	virtual const char *ErrorText(int rc);
	virtual bool CreatesControls() const;

private:
	// open a control file for writing: with "create_path" a missing file is created, with the directory of its device
	// if necessary; returns the descriptor, -1 (errno is set) if the file can be neither opened nor created.
	// A directory which can not be created is logged with logLevel (see OWFSDriver::AccessOnce())
	int OpenForWrite(const char *fname, int flags, int logLevel);
};

