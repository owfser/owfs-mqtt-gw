//
// owfs<->mqtt gateway/mapper/translator
// OWNET library based owfs access
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include "owfs_drv.h"

class OWFSDriverOWNET : public OWFSDriver {
public:
	OWFSDriverOWNET(const char *ownetlibname, class DrvConfig& c, MQTTConnector &mqttcli, int pollIntervalMs = 3000);
	virtual ~OWFSDriverOWNET();

	virtual int Init();

protected:
	virtual int AccessOnce(const char *fname, bool forWrite, int logLevel);
	virtual int ReadOnce(const char *fname, char *buf, size_t bufLen);
	virtual int WriteOnce(const char *fname, const char *val, size_t len, int logLevel);
	virtual int ScanBasePath();
	virtual const char *ErrorText(int rc);

private:
	const char *m_ownetLibName; // ownet library name override
	int m_ownetH; // there will be compile time errors if OWNET_HANDLE change from its current type
};

