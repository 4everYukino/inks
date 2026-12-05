#ifndef TESTS_WAL_TEST_UTILS_H
#define TESTS_WAL_TEST_UTILS_H

#include "wal/wal_common.h"

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

namespace wal_test {

inline void remove_dir_recursive(const std::string& path)
{
    DIR* dirp = ::opendir(path.c_str());
    if (dirp == nullptr) {
        (void)::unlink(path.c_str());
        return;
    }

    while (struct dirent* ent = ::readdir(dirp)) {
        if (std::strcmp(ent->d_name, ".") == 0 || std::strcmp(ent->d_name, "..") == 0)
            continue;

        const std::string child = path + "/" + ent->d_name;
        struct stat st {};
        if (::lstat(child.c_str(), &st) == 0 && S_ISDIR(st.st_mode))
            remove_dir_recursive(child);
        else
            (void)::unlink(child.c_str());
    }
    ::closedir(dirp);
    (void)::rmdir(path.c_str());
}

class Temp_Dir
{
public:
    explicit Temp_Dir(const char* prefix = "wal_test_")
    {
        std::string tmpl = std::string("/tmp/") + prefix + "XXXXXX";
        std::vector<char> buf(tmpl.begin(), tmpl.end());
        buf.push_back('\0');
        char* created = ::mkdtemp(buf.data());
        if (created != nullptr)
            _path = created;
    }

    ~Temp_Dir()
    {
        if (!_path.empty())
            remove_dir_recursive(_path);
    }

    Temp_Dir(const Temp_Dir&) = delete;
    Temp_Dir& operator=(const Temp_Dir&) = delete;

    const std::string& path() const { return _path; }

    std::string child(const std::string& name) const
    {
        return _path + "/" + name;
    }

private:
    std::string _path;
};

inline wal::Byte_View as_byte_view(const std::string& s)
{
    return wal::Byte_View{
        s.empty() ? nullptr : reinterpret_cast<const uint8_t*>(s.data()),
        s.size()
    };
}

inline std::string to_string(wal::Byte_View view)
{
    if (view.size == 0 || view.data == nullptr)
        return {};

    return std::string(reinterpret_cast<const char*>(view.data), view.size);
}

inline bool read_file_bytes(const std::string& path, std::vector<uint8_t>& out)
{
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0)
        return false;

    struct stat st {};
    if (::fstat(fd, &st) != 0 || st.st_size < 0) {
        ::close(fd);
        return false;
    }

    out.resize(static_cast<size_t>(st.st_size));
    size_t pos = 0;
    while (pos < out.size()) {
        const ssize_t n = ::read(fd, out.data() + pos, out.size() - pos);
        if (n <= 0) {
            ::close(fd);
            return false;
        }

        pos += static_cast<size_t>(n);
    }
    ::close(fd);
    return true;
}

inline bool write_file_bytes(const std::string& path, const std::vector<uint8_t>& data)
{
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return false;

    size_t pos = 0;
    while (pos < data.size()) {
        const ssize_t n = ::write(fd, data.data() + pos, data.size() - pos);
        if (n <= 0) {
            ::close(fd);
            return false;
        }

        pos += static_cast<size_t>(n);
    }
    ::close(fd);
    return true;
}

inline bool append_file_bytes(const std::string& path, const std::vector<uint8_t>& extra)
{
    const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
    if (fd < 0)
        return false;

    size_t pos = 0;
    while (pos < extra.size()) {
        const ssize_t n = ::write(fd, extra.data() + pos, extra.size() - pos);
        if (n <= 0) {
            ::close(fd);
            return false;
        }

        pos += static_cast<size_t>(n);
    }
    ::close(fd);
    return true;
}

inline bool file_exists(const std::string& path)
{
    struct stat st {};
    return ::stat(path.c_str(), &st) == 0;
}

inline uint64_t file_size(const std::string& path)
{
    struct stat st {};
    if (::stat(path.c_str(), &st) != 0 || st.st_size < 0)
        return 0;

    return static_cast<uint64_t>(st.st_size);
}

} // namespace wal_test

#endif
