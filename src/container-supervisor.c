#define _POSIX_C_SOURCE 200809L
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t stopping;
static void stop(int signal_number) { stopping = signal_number; }

static pid_t start(const char *program, char *const args[])
{
    pid_t pid = fork();
    if (pid == 0) {
        signal(SIGTERM, SIG_DFL);
        signal(SIGINT, SIG_DFL);
        execv(program, args);
        perror(program);
        _exit(127);
    }
    return pid;
}

int main(int argc, char **argv)
{
    struct sigaction action = { .sa_handler = stop };
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);
    setenv("SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED", "true", 1);
    setenv("SERVICEBUSLITE_CONTAINER_BIND", "true", 1);
    setenv("SERVICEBUSLITE_EXPLORER_CONTAINER_BIND", "true", 1);
    char **broker_args = calloc((size_t)argc + 1, sizeof(char *));
    if (!broker_args) return 1;
    broker_args[0] = "/app/ServiceBusLite.Native";
    for (int i = 1; i < argc; i++) broker_args[i] = argv[i];
    pid_t broker = start(broker_args[0], broker_args);
    free(broker_args);
    if (broker < 0) return 1;
    char *explorer_args[] = { "/usr/bin/dotnet", "/app/explorer/ServiceBusLite.Explorer.Host.dll", NULL };
    pid_t explorer = start(explorer_args[0], explorer_args);
    int result = 1, status;
    while (!stopping && explorer > 0) {
        pid_t exited = waitpid(-1, &status, 0);
        if (exited == broker) {
            broker = 0;
            fprintf(stderr, "Broker exited; stopping Explorer.\n");
            break;
        }
        if (exited == explorer) {
            explorer = 0;
            fprintf(stderr, "Explorer exited; stopping broker.\n");
            break;
        }
    }
    if (stopping) result = 0;
    if (broker > 0) kill(broker, SIGTERM);
    if (explorer > 0) kill(explorer, SIGTERM);
    /* Bound shutdown even if a child fails to stop. */
    for (int i = 0; i < 100 && (broker > 0 || explorer > 0); i++) {
        pid_t exited;
        while ((exited = waitpid(-1, &status, WNOHANG)) > 0) {
            if (exited == broker) broker = 0;
            if (exited == explorer) explorer = 0;
        }
        struct timespec delay = { .tv_nsec = 100000000 };
        nanosleep(&delay, NULL);
    }
    if (broker > 0) kill(broker, SIGKILL);
    if (explorer > 0) kill(explorer, SIGKILL);
    while (waitpid(-1, &status, 0) > 0) {}
    return result;
}
