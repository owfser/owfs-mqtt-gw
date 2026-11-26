//
// owfs<->mqtt gateway/mapper/translator
// File logger header
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//

#pragma once

/*
 * own logging functions
 */
void app_setlogfile(const char *filename);
// returns -1 if the log file set by app_setlogfile() can not be opened (logging goes to stderr then)
int app_openlog(const char *ident, int option, int facility);
// reopen the log file after rotation (thread-safe); returns 0 when logging goes to syslog, -1 on failure
int app_reopenlog(void);
int app_setlogmask(int mask);
// printf-like format checking for every logging call: syslog() and DBGLOG() end up in app_log()
#ifdef __GNUC__
#define APP_LOG_PRINTF_FMT __attribute__ ((format (printf, 2, 3)))
#else
#define APP_LOG_PRINTF_FMT
#endif
void app_log (int level, const char *fmt, ...) APP_LOG_PRINTF_FMT;
void app_closelog(void);

/*
 * tiny helper: set log mask by level name (EMERG ... DEBUG) or by number; returns -1 for unknown name
 */
int _setlogmask_str(const char *val);

/*
 * compile-time selective logging
 */
#ifdef DEBUG_BUILD
#define DBGLOG(level, fmt, ...) app_log(level, fmt, __VA_ARGS__)
#define DBGLOG0(level, str) app_log(level, str)
#else
#define DBGLOG(level, fmt, ...)
#define DBGLOG0(level, str)
#endif

/*
 * interceptors for syslog calls
 */
#define syslog app_log
#define openlog app_openlog
#define setlogmask app_setlogmask
#define closelog app_closelog


