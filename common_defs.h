//
// owfs<->mqtt gateway/mapper/translator
// Portability definitions
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once

#include <chrono>

using namespace std;
using std::chrono::time_point;
using std::chrono::duration_cast;
using std::chrono::milliseconds;
using std::chrono::seconds;
using std::chrono::minutes;
using std::chrono::hours;
using std::chrono::steady_clock;

typedef std::chrono::steady_clock TClock;
typedef std::chrono::time_point<TClock> TPoint;

// milliseconds since the clock epoch; always long long to match %lld in log formats on any ABI
#define TP2MSEC(tp) ((long long)std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch()).count())
#define NOW TClock::now()
#define NOWMSEC TP2MSEC(NOW)


#include <stdio.h>
#include <limits.h>
#include <stddef.h>

#ifndef _MSC_VER
#define __STDC_LIMIT_MACROS
#include <stdint.h>
#ifndef FIELD_OFFSET
# define FIELD_OFFSET(type, member) offsetof(type, member)
#endif
#include <sys/types.h>
#endif

#ifdef _MSC_VER
#include <windows.h>
typedef __int64 int64_t;
typedef __int32 int32_t;
typedef unsigned __int64 uint64_t;
typedef unsigned __int32 uint32_t;
typedef INT_PTR intptr_t;
typedef UINT_PTR uintptr_t;
#ifndef INT32_MAX
// for older VC
#define INT32_MAX	INT_MAX
#define INT32_MIN	INT_MIN
#define UINT32_MAX	UINT_MAX
#define INT64_MIN	_I64_MIN
#define INT64_MAX	_I64_MAX
#define UINT64_MAX	_UI64_MAX
#endif

#elif defined(__linux__) || defined(__CYGWIN__)
typedef u_int64_t uint64_t;
typedef u_int32_t uint32_t;
#ifndef __intptr_t_defined
#define __intptr_t_defined
#if __WORDSIZE == 64
typedef long int                intptr_t;
typedef unsigned long int       uintptr_t;

#else
typedef int                     intptr_t;
typedef unsigned int            uintptr_t;
#endif
#endif

#else
#error unknown platform
#endif

#ifndef MAX_PATH
#define MAX_PATH FILENAME_MAX
#endif


#ifndef USED
#ifdef __GNUC__
#define USED  __attribute__ ((__used__))
#else
#define USED
#endif
#endif


#if defined(_MSC_VER)

#define aton _atoi64
#define ntoa _i64toa

#define strtoll _strtoi64
#define strtoull _strtoui64 

#define stat _stat
#define ftello _ftelli64

#elif defined(__linux__) || defined(__CYGWIN__)

#define aton atoll
inline char* ntoa(long value, char* result, int base) {
	// check that the base if valid
	if (base < 2 || base > 36) { *result = '\0'; return result; }
	
	char* ptr = result, *ptr1 = result, tmp_char;
	long tmp_value;
	
	do {
		tmp_value = value;
		value /= base;
		*ptr++ = "zyxwvutsrqponmlkjihgfedcba9876543210123456789abcdefghijklmnopqrstuvwxyz" [35 + (tmp_value - value * base)];
	} while ( value );
	
	// Apply negative sign
	if (tmp_value < 0) *ptr++ = '-';
	*ptr-- = '\0';
	while(ptr1 < ptr) {
		tmp_char = *ptr;
		*ptr--= *ptr1;
		*ptr1++ = tmp_char;
	}
	return result;
}
#else

#error unknown platform

#endif

//
// *printf features
//
#ifdef _MSC_VER
// formatting patterns for 64-bit data
#define FMTI64D "I64d"
#define FMTI64U "I64u"
#define FMTI64X "I64x"
// unified proxy macro to pass actual buffer site 
#define SNPRLEN(n) ((sizeof(n)) - 1)
#define snprintf _snprintf
#else
#define FMTI64D "lld"
#define FMTI64U "llu"
#define FMTI64X "llx"
#define SNPRLEN(n) ((sizeof(n)))
#endif

//
// Syslog
//
#ifdef _MSC_VER

#define	LOG_EMERG	0
#define	LOG_ALERT	1
#define	LOG_CRIT	2
#define	LOG_ERR		3
#define	LOG_WARNING	4
#define	LOG_NOTICE	5
#define	LOG_INFO	6
#define	LOG_DEBUG	7

#define	LOG_PRIMASK	0x07

#define	LOG_PRI(p)	((p) & LOG_PRIMASK)
#define	LOG_MAKEPRI(fac, pri)	(((fac) << 3) | (pri))

#define	LOG_KERN	(0<<3)
#define	LOG_USER	(1<<3)
#define	LOG_MAIL	(2<<3)
#define	LOG_DAEMON	(3<<3)
#define	LOG_AUTH	(4<<3)
#define	LOG_SYSLOG	(5<<3)
#define	LOG_LPR		(6<<3)
#define	LOG_NEWS	(7<<3)
#define	LOG_UUCP	(8<<3)
#define	LOG_CRON	(9<<3)
#define	LOG_AUTHPRIV	(10<<3)
#define LOG_FTP		(11<<3)

/* Codes through 15 are reserved for system use */
#define LOG_LOCAL0	(16<<3)
#define LOG_LOCAL1	(17<<3)
#define LOG_LOCAL2	(18<<3)
#define LOG_LOCAL3	(19<<3)
#define LOG_LOCAL4	(20<<3)
#define LOG_LOCAL5	(21<<3)
#define LOG_LOCAL6	(22<<3)
#define LOG_LOCAL7	(23<<3)

#define	LOG_NFACILITIES	24
#define	LOG_FACMASK	0x03f8
#define	LOG_FAC(p)	(((p) & LOG_FACMASK) >> 3)

#define	LOG_MASK(pri)	(1 << (pri))
#define	LOG_UPTO(pri)	((1 << ((pri)+1)) - 1)

/*
 * Option flags for openlog.
 */
#define LOG_PID         0x01    /* log the pid with each message */
#define LOG_CONS        0x02    /* log on the console if errors in sending */
#define LOG_ODELAY      0x04    /* delay open until first syslog() (default) */
#define LOG_NDELAY      0x08    /* don't delay open */
#define LOG_NOWAIT      0x10    /* don't wait for console forks: DEPRECATED */
#define LOG_PERROR      0x20    /* log to stderr as well */

#define closelog()
#define openlog(a, b, c)
#define setlogmask(a);
void syslog(int, const char *, ...);

#else

#include <syslog.h>

#endif

//
// Compiler probing
//
#define ___str(n) #n
#define ___n2t(n) ___str(n)
#ifdef _MSC_VER
#ifdef _WIN64
#define COMPILER_BITS 64
#else
#define COMPILER_BITS 32
#endif
#ifdef __INTEL_COMPILER
#define COMPILER_STR "ICL ver " ___n2t(__INTEL_COMPILER) "/" ___n2t(COMPILER_BITS)
#else
#define COMPILER_STR "MSC ver " ___n2t(_MSC_VER) "/" ___n2t(COMPILER_BITS)
#endif
#elif __GNUC__
#if __GNUC__ > 3 
#define COMPILER_STR "GNUC ver " ___n2t(__GNUC__) "." ___n2t(__GNUC_MINOR__) "." ___n2t(__GNUC_PATCHLEVEL__)  "/" ___n2t(__WORDSIZE)
#else
#define COMPILER_STR "GNUC ver " ___n2t(__GNUC__) "." ___n2t(__GNUC_MINOR__) "/" ___n2t(__WORDSIZE)
#endif
#endif

