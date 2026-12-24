/* What a build gets back from the system calls Nix's sandbox filters or
 * a service manager's might: one "call answer" line each. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/openat2.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#include <unistd.h>

#ifndef SYS_fchmodat2
#define SYS_fchmodat2 452
#endif

static void answer(const char *call, long rc)
{
    printf("%s %s\n", call, rc < 0 ? strerrorname_np(errno) : "ok");
}

/* getpid (20 on i386) through int $0x80, which the kernel clobbers r8-r11 for */
static long i386_getpid(void)
{
    long rc;
    __asm__ volatile("int $0x80" : "=a"(rc) : "a"(20L) : "r8", "r9", "r10", "r11", "memory");
    if (rc < 0) {
        errno = (int)-rc;
        return -1;
    }
    return rc;
}

int main(void)
{
    char buf[64];
    int fd = open("f", O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        perror("f");
        return 1;
    }
    answer("setxattr", setxattr("f", "user.t", "v", 1, 0));
    answer("lsetxattr", lsetxattr("f", "user.t", "v", 1, 0));
    answer("fsetxattr", fsetxattr(fd, "user.t", "v", 1, 0));
    answer("getxattr", getxattr("f", "user.t", buf, sizeof buf));
    answer("lgetxattr", lgetxattr("f", "user.t", buf, sizeof buf));
    answer("fgetxattr", fgetxattr(fd, "user.t", buf, sizeof buf));
    answer("listxattr", listxattr("f", buf, sizeof buf));
    answer("llistxattr", llistxattr("f", buf, sizeof buf));
    answer("flistxattr", flistxattr(fd, buf, sizeof buf));
    answer("chmod-setuid", chmod("f", 04755));
    answer("chmod-setgid", chmod("f", 02755));
    answer("fchmod-setuid", fchmod(fd, 04755));
    answer("fchmodat-setgid", fchmodat(AT_FDCWD, "f", 02755, 0));
    answer("fchmodat2-setuid", syscall(SYS_fchmodat2, AT_FDCWD, "f", 04755, 0));
    answer("chmod-plain", chmod("f", 0755));
    /* filtered by systemd's RestrictSUIDSGID, not by Nix */
    struct open_how how = { .flags = O_RDONLY };
    answer("openat2", syscall(SYS_openat2, AT_FDCWD, "f", &how, sizeof how));
    answer("open-setuid", open("g", O_WRONLY | O_CREAT, 04755));
    answer("mkdir-setgid", mkdir("d", 02755));
    printf("session %d\n", (int)getsid(0));
    answer("i386-getpid", i386_getpid());
    /* The filter judges the call before the kernel does; what the
     * kernel then answers depends on whether it has the x32 ABI. */
    answer("x32-getpid", syscall(0x40000000 | SYS_getpid));
    return 0;
}
