#include <iostream>
#include <cstring>
#include <csignal>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <cerrno>

constexpr const char* SHM_NAME = "/demo_lifecycle_shm";

// Data structure stored inside shared memory
struct SharedData {
    pid_t owner_pid;
    int counter;
    char message[128];
};

// Helper: Check if a process ID is currently alive
bool is_process_alive(pid_t pid) {
    if (pid <= 0) return false;
    // kill with signal 0 checks existence without sending an actual signal
    return (kill(pid, 0) == 0 || errno == EPERM);
}

int main(int argc, char* argv[]) {
    bool simulate_crash = (argc > 1 && std::string(argv[1]) == "--crash");

    std::cout << "[PID " << getpid() << "] Starting shared memory lifecycle demo...\n";

    // =========================================================================
    // STAGE 1: CREATION & CRASH RECOVERY
    // =========================================================================
    int fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);

    if (fd == -1 && errno == EEXIST) {
        std::cout << "[Recovery] Segment '" << SHM_NAME << "' already exists!\n";

        // Open the existing segment to inspect who owns it
        int existing_fd = shm_open(SHM_NAME, O_RDWR, 0666);
        if (existing_fd == -1) {
            perror("shm_open (existing)");
            return 1;
        }

        SharedData* old_data = static_cast<SharedData*>(
            mmap(nullptr, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, existing_fd, 0)
        );

        if (old_data != MAP_FAILED) {
            std::cout << "[Recovery] Found leftover data -> Owner PID: " << old_data->owner_pid
                      << ", Counter: " << old_data->counter
                      << ", Msg: \"" << old_data->message << "\"\n";

            if (is_process_alive(old_data->owner_pid)) {
                std::cerr << "[Error] Owner process " << old_data->owner_pid << " is still running! Aborting.\n";
                munmap(old_data, sizeof(SharedData));
                close(existing_fd);
                return 1;
            } else {
                std::cout << "[Recovery] Owner PID " << old_data->owner_pid 
                          << " is DEAD. Unlinking orphaned segment...\n";
            }
            munmap(old_data, sizeof(SharedData));
        }
        close(existing_fd);

        // Destroy the orphaned segment and recreate a fresh one
        shm_unlink(SHM_NAME);
        fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
    }

    if (fd == -1) {
        perror("shm_open");
        return 1;
    }

    // Set size of the newly created shared memory object
    if (ftruncate(fd, sizeof(SharedData)) == -1) {
        perror("ftruncate");
        return 1;
    }

    // =========================================================================
    // STAGE 2: ATTACHMENT (MAPPING)
    // =========================================================================
    SharedData* data = static_cast<SharedData*>(
        mmap(nullptr, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0)
    );
    if (data == MAP_FAILED) {
        perror("mmap");
        return 1;
    }
    // File descriptor can be closed immediately after mmap succeeds
    close(fd);

    // =========================================================================
    // STAGE 3: ACCESS & MODIFICATION
    // =========================================================================
    data->owner_pid = getpid();
    data->counter = 42;
    std::snprintf(data->message, sizeof(data->message), "Written by PID %d", getpid());

    std::cout << "[Active] Initialized shared memory -> Counter: " << data->counter
              << ", Msg: \"" << data->message << "\"\n";

    // Simulate an abrupt crash (SIGKILL cannot be caught or cleaned up by the app)
    if (simulate_crash) {
        std::cout << "[Crash] Simulating abrupt crash via SIGKILL (leaving orphaned segment)...\n";
        std::cout.flush();
        raise(SIGKILL);
    }

    // =========================================================================
    // STAGE 4: DETACHMENT (UNMAPPING)
    // =========================================================================
    std::cout << "[Cleanup] Detaching memory...\n";
    if (munmap(data, sizeof(SharedData)) == -1) {
        perror("munmap");
    }

    // =========================================================================
    // STAGE 5: DESTRUCTION (UNLINKING)
    // =========================================================================
    std::cout << "[Cleanup] Unlinking shared memory segment...\n";
    if (shm_unlink(SHM_NAME) == -1) {
        perror("shm_unlink");
    }

    std::cout << "[Done] Clean exit.\n";
    return 0;
}
