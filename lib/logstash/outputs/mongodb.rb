# encoding: utf-8
require "logstash/outputs/base"
require "logstash/namespace"
require "mongo"
require_relative "bson/big_decimal"
require_relative "bson/logstash_timestamp"

# This output writes events to MongoDB.
class LogStash::Outputs::Mongodb < LogStash::Outputs::Base

  config_name "mongodb"

  # A MongoDB URI to connect to.
  # See http://docs.mongodb.org/manual/reference/connection-string/.
  config :uri, :validate => :string, :required => true

  # The database to use.
  config :database, :validate => :string, :required => true

  # The collection to use. This value can use `%{foo}` values to dynamically
  # select a collection based on data in the event.
  config :collection, :validate => :string, :required => true

  # If true, store the @timestamp field in MongoDB as an ISODate type instead
  # of an ISO8601 string.  For more information about this, see
  # http://www.mongodb.org/display/DOCS/Dates.
  config :isodate, :validate => :boolean, :default => false

  # The number of seconds to wait after failure before retrying.
  config :retry_delay, :validate => :number, :default => 3, :required => false

  # If true, an "_id" field will be added to the document before insertion.
  # The "_id" field will use the timestamp of the event and overwrite an existing
  # "_id" field in the event.
  config :generateId, :validate => :boolean, :default => false


  # Bulk insert flag, set to true to allow bulk insertion, else it will insert events one by one.
  config :bulk, :validate => :boolean, :default => false
  # Bulk interval, Used to insert events periodically if the "bulk" flag is activated.
  config :bulk_interval, :validate => :number, :default => 2
  # Bulk events number, if the number of events to insert into a collection raise that limit, it will be bulk inserted
  # whatever the bulk interval value (mongodb hard limit is 1000).
  config :bulk_size, :validate => :number, :default => 900, :maximum => 999, :min => 2

  # Mutex used to synchronize access to 'documents'
  @@mutex = Mutex.new

  DUPLICATE_KEY_CODE = 11000

  def register
    if @bulk_size > 1000
      raise LogStash::ConfigurationError, "Bulk size must be lower than '1000', currently '#{@bulk_size}'"
    end

    Mongo::Logger.logger = @logger
    conn = Mongo::Client.new(@uri)
    @db = conn.use(@database)

    @closed = Concurrent::AtomicBoolean.new(false)
    @documents = {}

    @bulk_thread = Thread.new(@bulk_interval) do |bulk_interval|
      while @closed.false? do
        sleep(bulk_interval)

        @@mutex.synchronize do
          @documents.each do |collection, values|
            if values.length > 0
              begin
                @db[collection].insert_many(values, :ordered => false)
              rescue => e
                raise unless duplicate_key_error?(e)
                # The unordered bulk insert stored everything but the duplicates.
                @logger.warn("Skipping insert because of a duplicate key error", :exception => e)
              end
              @documents.delete(collection)
            end
          end
        end
      end
    end
  end

  def receive(event)
    begin
      # Our timestamp object now has a to_bson method, using it here
      # {}.merge(other) so we don't taint the event hash innards
      document = {}.merge(event.to_hash)

      if !@isodate
        timestamp = event.timestamp
        if timestamp
          # not using timestamp.to_bson
          document["@timestamp"] = timestamp.to_json
        else
          @logger.warn("Cannot set MongoDB document `@timestamp` field because it does not exist in the event", :event => event)
        end
      end

      if @generateId
        document["_id"] = BSON::ObjectId.new
      end

      if @bulk
        collection = event.sprintf(@collection)
        @@mutex.synchronize do
          if(!@documents[collection])
            @documents[collection] = []
          end
          @documents[collection].push(document)

          if(@documents[collection].length >= @bulk_size)
            # unordered, so a duplicate key doesn't keep the other documents from being inserted
            @db[collection].insert_many(@documents[collection], :ordered => false)
            @documents.delete(collection)
          end
        end
      else
        @db[event.sprintf(@collection)].insert_one(document)
      end
    rescue => e
      if duplicate_key_error?(e)
        # On a duplicate key error, skip the insert.
        # We could check if the duplicate key err is the _id key
        # and generate a new primary key.
        # If the duplicate key error is on another field, we have no way
        # to fix the issue.
        @logger.warn("Skipping insert because of a duplicate key error", :event => event, :exception => e)
        if @bulk
          # The unordered bulk insert stored everything but the duplicates, drop the batch
          # so it isn't sent (and fails) again with every following event.
          @@mutex.synchronize { @documents.delete(event.sprintf(@collection)) }
        end
      else
        @logger.warn("Failed to send event to MongoDB, retrying in #{@retry_delay.to_s} seconds", :event => event, :exception => e)
        sleep(@retry_delay)
        retry
      end
    end
  end

  # Duplicate key errors are reported with code 11000. Recent versions of the
  # mongo driver prefix the message with the error code ("[11000]: E11000 ..."),
  # so the message alone can't be anchored; it is only used as a fallback.
  # A bulk write reports the codes of the failed documents in its result.
  def duplicate_key_error?(error)
    return true if error.respond_to?(:code) && error.code == DUPLICATE_KEY_CODE
    if error.is_a?(Mongo::Error::BulkWriteError)
      # Only a duplicate if every failed document was one. The message lists all
      # write errors, so it must not be used as a fallback here.
      write_errors = (error.result || {})['writeErrors']
      return write_errors.is_a?(Array) && !write_errors.empty? &&
             write_errors.all? { |we| we.is_a?(Hash) && we['code'] == DUPLICATE_KEY_CODE }
    end
    !!(error.message =~ /E11000/)
  end

  def close
    @closed.make_true
    @bulk_thread.wakeup
    @bulk_thread.join
  end
end
