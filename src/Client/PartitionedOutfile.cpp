#include <Client/PartitionedOutfile.h>

#include <fcntl.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnSparse.h>
#include <Common/Base64.h>
#include <Common/assert_cast.h>
#include <Common/atomicRename.h>
#include <Common/Exception.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatFactory.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IOutputFormat.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LIMIT_EXCEEDED;
    extern const int UNKNOWN_FORMAT;
}

namespace
{
constexpr size_t max_open_writers = 16;
constexpr size_t max_partitions = 1024;
constexpr size_t max_parts = 16384;

size_t resolveKeyPosition(const Block & header, const String & name)
{
    std::optional<size_t> position;
    for (size_t i = 0; i < header.columns(); ++i)
    {
        if (header.getByPosition(i).name != name)
            continue;
        if (position)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "INTO OUTFILE partition column '{}' is ambiguous", name);
        position = i;
    }
    if (!position)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "INTO OUTFILE partition column '{}' is missing from the result", name);
    return *position;
}
}

struct PartitionedOutfile::Writer
{
    size_t part;
    std::unique_ptr<WriteBuffer> buffer;
    WriteBufferFromFile & file;
    OutputFormatPtr output;

    Writer(size_t part_, std::unique_ptr<WriteBuffer> buffer_, WriteBufferFromFile & file_)
        : part(part_), buffer(std::move(buffer_)), file(file_)
    {
    }

    ~Writer()
    {
        output.reset();
        buffer->cancel();
    }
};

PartitionedOutfile::PartitionedOutfile(
    std::filesystem::path directory_,
    const Block & header_,
    const String & column,
    String format_,
    CompressionMethod compression_,
    int compression_level_,
    SnappyMode snappy_mode_,
    ContextPtr context_,
    FormatSettings format_settings_)
    : directory(std::move(directory_))
    , header(header_.cloneEmpty())
    , key_position(resolveKeyPosition(header, column))
    , format(std::move(format_))
    , compression(compression_)
    , compression_level(compression_level_)
    , snappy_mode(snappy_mode_)
    , context(std::move(context_))
    , format_settings(std::move(format_settings_))
{
    if (!FormatFactory::instance().isOutputFormat(format))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown output format '{}'", format);

    /// Avoid background formatting for formats which can squash blocks on a timer.
    format_settings.pretty.squash_consecutive_ms = 0;
    format_settings.pretty.squash_max_wait_ms = 0;
}

PartitionedOutfile::~PartitionedOutfile() = default;

size_t PartitionedOutfile::findPartition(std::string_view key)
{
    if (const auto it = partition_by_key.find(key); it != partition_by_key.end())
        return it->second;

    if (partitions.size() == max_partitions)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Partitioned INTO OUTFILE exceeds the limit of {} partitions", max_partitions);

    const size_t id = partitions.size();
    const auto it = partition_by_key.emplace(String(key), id).first;
    partitions.push_back({&it->first, std::nullopt});
    return id;
}

PartitionedOutfile::Writer & PartitionedOutfile::getWriter(size_t partition)
{
    auto & entry = partitions[partition];
    if (entry.writer)
    {
        writers.splice(writers.begin(), writers, *entry.writer);
        return writers.front();
    }

    if (parts.size() == max_parts)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Partitioned INTO OUTFILE exceeds the limit of {} parts", max_parts);

    if (writers.size() == max_open_writers)
        closeOldestWriter();

    String path = fmt::format("partition-{}-part-{}", partition, entry.next_part++);
    auto file = std::make_unique<WriteBufferFromFile>(
        (directory / path).string(), DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_CREAT | O_EXCL);
    auto & file_buffer = *file;
    auto buffer = wrapWriteBufferWithCompressionMethod(std::move(file), compression, compression_level, 0, snappy_mode);
    writers.emplace_front(parts.size(), std::move(buffer), file_buffer);
    entry.writer = writers.begin();
    parts.push_back({std::move(path), partition});

    auto & writer = writers.front();
    writer.output = context->getOutputFormat(format, *writer.buffer, header, format_settings);
    return writer;
}

void PartitionedOutfile::closeOldestWriter()
{
    auto & writer = writers.back();
    auto & part = parts[writer.part];
    writer.output->finalize();
    writer.output.reset();
    writer.buffer->finalize();
    writer.file.close();
    part.bytes = std::filesystem::file_size(directory / part.path);
    partitions[part.partition].writer.reset();
    writers.pop_back();
}

void PartitionedOutfile::write(const Block & block)
{
    const auto & key = block.getByPosition(key_position);
    const auto serialization = key.type->getDefaultSerialization();
    const auto key_column = removeSpecialRepresentations(key.column);
    const auto * constant = typeid_cast<const ColumnConst *>(key_column.get());
    const auto & values = constant ? constant->getDataColumn() : *key_column;
    const size_t rows = block.rows();

    WriteBufferFromOwnString key_buffer;
    auto encode = [&](size_t row)
    {
        key_buffer.restart();
        serialization->serializeBinary(values, row, key_buffer, format_settings);
        return key_buffer.stringView();
    };

    const String first_key(encode(0));
    size_t different = rows;
    if (!constant)
    {
        different = 1;
        if (values.isFixedAndContiguous())
        {
            const auto first_value = values.getDataAt(0);
            while (different < rows && values.getDataAt(different) == first_value)
                ++different;
        }
        else
        {
            while (different < rows && encode(different) == first_key)
                ++different;
        }
    }

    const auto first_partition = findPartition(first_key);
    auto write_block = [&](size_t partition, const Block & data)
    {
        auto & writer = getWriter(partition);
        writer.output->write(materializeBlock(data, !writer.output->supportsSpecialSerializationKinds()));
        parts[writer.part].rows += data.rows();
    };

    if (different == rows)
    {
        write_block(first_partition, block);
        return;
    }

    struct Selection
    {
        size_t partition;
        MutableColumnPtr rows;
    };
    std::vector<Selection> selections;
    std::vector<size_t> selection_by_partition(partitions.size());
    auto get_indexes = [&](size_t partition) -> ColumnUInt64::Container &
    {
        selection_by_partition.resize(partitions.size());
        auto & selection = selection_by_partition[partition];
        if (selection == 0)
        {
            selections.push_back({partition, ColumnUInt64::create()});
            selection = selections.size();
        }
        return assert_cast<ColumnUInt64 &>(*selections[selection - 1].rows).getData();
    };

    auto & first_indexes = get_indexes(first_partition);
    for (size_t row = 0; row < different; ++row)
        first_indexes.push_back(row);

    for (size_t row = different; row < rows; ++row)
        get_indexes(findPartition(encode(row))).push_back(row);

    /// A native result can carry detached columns that do not implement `index`.
    /// Expand special representations once before selecting rows for each partition.
    auto columns = block.getColumns();
    for (size_t i = 0; i < columns.size(); ++i)
        columns[i] = i == key_position ? key_column : removeSpecialRepresentations(columns[i]);

    for (const auto & selection : selections)
    {
        Block selected = header;
        for (size_t i = 0; i < selected.columns(); ++i)
            selected.getByPosition(i).column = columns[i]->index(*selection.rows, 0);
        write_block(selection.partition, selected);
    }
}

bool PartitionedOutfile::finish(const std::function<bool()> & cancelled)
{
    while (!writers.empty())
    {
        if (cancelled())
            return false;
        closeOldestWriter();
    }

    if (cancelled())
        return false;

    const auto temporary_path = directory / "manifest.json.tmp";
    WriteBufferFromFile manifest(temporary_path.string(), DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_CREAT | O_EXCL);
    auto write_string = [&](std::string_view value) { writeJSONString(value, manifest, format_settings); };

    manifest << "{\n  \"version\":1,\n  \"format\":";
    write_string(format);
    manifest << ",\n  \"compression\":";
    write_string(compression == CompressionMethod::None ? "none" : toContentEncodingName(compression));
    manifest << ",\n  \"partition_column\":";
    write_string(header.getByPosition(key_position).name);
    manifest << ",\n  \"partition_key_encoding\":\"clickhouse-binary-base64\",\n  \"schema\":[";

    for (size_t i = 0; i < header.columns(); ++i)
    {
        if (i != 0)
            manifest << ',';
        const auto & column = header.getByPosition(i);
        manifest << "{\"name\":";
        write_string(column.name);
        manifest << ",\"type\":";
        write_string(column.type->getName());
        manifest << '}';
    }

    manifest << "],\n  \"parts\":[";
    std::vector<String> encoded_keys;
    encoded_keys.reserve(partitions.size());
    for (const auto & partition : partitions)
        encoded_keys.push_back(base64Encode(*partition.key));

    for (size_t i = 0; i < parts.size(); ++i)
    {
        if (i != 0)
            manifest << ',';
        const auto & part = parts[i];
        manifest << "\n    {\"path\":";
        write_string(part.path);
        manifest << ",\"partition_key\":";
        write_string(encoded_keys[part.partition]);
        manifest << ",\"rows\":" << part.rows << ",\"bytes\":" << part.bytes << '}';
    }

    manifest << "\n  ]\n}\n";
    manifest.close();
    if (cancelled())
        return false;
    renameNoReplace(temporary_path.string(), (directory / "manifest.json").string());
    return true;
}

}
