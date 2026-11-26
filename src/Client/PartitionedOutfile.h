#pragma once

#include <filesystem>
#include <functional>
#include <list>
#include <optional>
#include <vector>
#include <unordered_map>

#include <Core/Block.h>
#include <Formats/FormatSettings.h>
#include <IO/CompressionMethod.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class PartitionedOutfile
{
public:
    PartitionedOutfile(
        std::filesystem::path directory_,
        const Block & header_,
        const String & column,
        String format_,
        CompressionMethod compression_,
        int compression_level_,
        SnappyMode snappy_mode_,
        ContextPtr context_,
        FormatSettings format_settings_);
    ~PartitionedOutfile();

    void write(const Block & block);
    /// Return false if interrupted before publishing the manifest.
    bool finish(const std::function<bool()> & cancelled);

private:
    struct Writer;

    struct Part
    {
        String path;
        size_t partition;
        size_t rows = 0;
        uintmax_t bytes = 0;
    };

    struct Partition
    {
        const String * key;
        std::optional<std::list<Writer>::iterator> writer;
        size_t next_part = 0;
    };

    struct KeyHash
    {
        using is_transparent = void;
        size_t operator()(std::string_view key) const { return std::hash<std::string_view>{}(key); }
    };

    size_t findPartition(std::string_view key);
    Writer & getWriter(size_t partition);
    void closeOldestWriter();

    std::filesystem::path directory;
    Block header;
    size_t key_position;
    String format;
    CompressionMethod compression;
    int compression_level;
    SnappyMode snappy_mode;
    ContextPtr context;
    FormatSettings format_settings;

    std::unordered_map<String, size_t, KeyHash, std::equal_to<>> partition_by_key;
    std::vector<Partition> partitions;
    std::vector<Part> parts;
    std::list<Writer> writers;
};

}
