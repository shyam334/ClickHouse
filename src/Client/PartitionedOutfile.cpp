#include <Client/PartitionedOutfile.h>

#include <algorithm>
#include <fcntl.h>
#include <unordered_set>

#include <boost/algorithm/string/case_conv.hpp>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnSparse.h>
#include <Common/Base64.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/assert_cast.h>
#include <Common/atomicRename.h>
#include <Common/Exception.h>
#include <Common/isValidUTF8.h>
#include <Core/Settings.h>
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
namespace Setting
{
    extern const SettingsChar format_csv_delimiter;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LIMIT_EXCEEDED;
}

namespace
{
constexpr size_t max_open_writers = 16;
constexpr size_t max_partitions = 1024;
constexpr size_t max_parts = 16384;
constexpr std::string_view csv_formats[] = {"csv", "csvwithnames", "csvwithnamesandtypes"};
constexpr std::string_view tsv_formats[] = {
    "tsv", "tsvwithnames", "tsvwithnamesandtypes",
    "tabseparated", "tabseparatedwithnames", "tabseparatedwithnamesandtypes"};

bool isCSV(std::string_view name)
{
    return std::ranges::find(csv_formats, name) != std::end(csv_formats);
}

void validateManifestText(std::string_view value)
{
    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partitioned INTO OUTFILE requires UTF-8 column names and type names");
}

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
    const String & key_name,
    String format_,
    CompressionMethod compression_,
    int compression_level_,
    SnappyMode snappy_mode_,
    ContextPtr context_)
    : directory(std::move(directory_))
    , header(header_.cloneEmpty())
    , key_position(resolveKeyPosition(header, key_name))
    , format(std::move(format_))
    , compression(compression_)
    , compression_level(compression_level_)
    , snappy_mode(snappy_mode_)
    , context(std::move(context_))
{
    const auto normalized_format = boost::to_lower_copy(format);
    const bool csv = isCSV(normalized_format);
    const bool json = normalized_format == "json";
    if (!csv && !json && std::ranges::find(tsv_formats, normalized_format) == std::end(tsv_formats))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Partitioned INTO OUTFILE does not support format '{}'. Use CSV, TSV, their header variants, or JSON", format);

    std::unordered_set<std::string_view> names;
    for (const auto & column : header)
    {
        validateManifestText(column.name);
        validateManifestText(column.type->getName());
        if (json && !names.emplace(column.name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Partitioned INTO OUTFILE with JSON requires unique result column names. Column '{}' is repeated", column.name);
    }

    /// Use the default serialization settings so readers can reconstruct them from the manifest.
    static const Settings default_settings;
    format_settings = getFormatSettings(context, default_settings);
    if (csv)
    {
        const char delimiter = context->getSettingsRef()[Setting::format_csv_delimiter];
        if (delimiter < '!' || delimiter > '~' || delimiter == '"' || delimiter == '\'')
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partitioned INTO OUTFILE requires a printable, non-whitespace CSV delimiter other than a quote");
        format_settings.csv.delimiter = delimiter;
        format_settings.csv.tuple_delimiter = delimiter;
    }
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
    if (compression == CompressionMethod::Snappy)
    {
        manifest << ",\n  \"compression_settings\":{\"snappy_mode\":";
        write_string(snappy_mode == SnappyMode::Framed ? "framed" : "basic");
        manifest << '}';
    }
    manifest << ",\n  \"format_settings\":{\"session_timezone\":";
    write_string(DateLUT::instance().getTimeZone());
    if (isCSV(boost::to_lower_copy(format)))
    {
        manifest << ",\"format_csv_delimiter\":";
        write_string(std::string_view(&format_settings.csv.delimiter, 1));
    }
    manifest << '}';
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
