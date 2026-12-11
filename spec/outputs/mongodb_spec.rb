# encoding: utf-8
require_relative "../spec_helper"
require "logstash/plugin"
require "timeout"

describe LogStash::Outputs::Mongodb do

  let(:uri)        { 'mongodb://localhost:27017' }
  let(:database)   { 'logstash' }
  let(:collection) { 'logs' }

  let(:config) {{
    "uri" => uri,
    "database" => database,
    "collection" => collection
  }}

  it "should register and close" do
    plugin = LogStash::Plugin.lookup("output", "mongodb").new(config)
    expect {plugin.register}.to_not raise_error
    plugin.close
  end

  describe "receive" do
    subject! { LogStash::Outputs::Mongodb.new(config) }

    let(:event)      { LogStash::Event.new(properties) }
    let(:connection) { double("connection") }
    let(:client)     { double("client") }
    let(:collection) { double("collection") }

    before(:each) do
      allow(Mongo::Client).to receive(:new).and_return(connection)
      allow(connection).to receive(:use).and_return(client)
      allow(client).to receive(:[]).and_return(collection)
      allow(collection).to receive(:insert_one)
      subject.register
    end

    after(:each) do
      subject.close
    end

    describe "#send" do
      let(:properties) {{
        "message" => "This is a message!",
        "uuid" => SecureRandom.uuid,
        "number" => BigDecimal.new("4321.1234"),
        "utf8" => "żółć"
      }}

      it "should send the event to the database" do
        expect(collection).to receive(:insert_one)
        subject.receive(event)
      end
    end

    describe "no event @timestamp" do
      let(:properties) { { "message" => "foo" } }

      it "should not contain a @timestamp field in the mongo document" do
        expect(event).to receive(:timestamp).and_return(nil)
        expect(event).to receive(:to_hash).and_return(properties)
        expect(collection).to receive(:insert_one).with(properties)
        subject.receive(event)
      end
    end

    describe "generateId" do
      let(:properties) { { "message" => "foo" } }
      let(:config) {{
          "uri" => uri,
          "database" => database,
          "collection" => collection,
          "generateId" => true
      }}

      it "should contain a BSON::ObjectId as _id" do
        expect(BSON::ObjectId).to receive(:new).and_return("BSON::ObjectId")
        expect(event).to receive(:timestamp).and_return(nil)
        expect(event).to receive(:to_hash).and_return(properties)
        expect(collection).to receive(:insert_one).with(properties.merge("_id" => "BSON::ObjectId"))
        subject.receive(event)
      end
    end

    describe "errors" do
      let(:properties) { { "message" => "foo" } }
      let(:config) {{
          "uri" => uri,
          "database" => database,
          "collection" => collection,
          "retry_delay" => 0
      }}
      let(:duplicate_message) do
        "[11000]: E11000 duplicate key error collection: logstash.logs index: _id_ dup key: { _id: \"1\" }"
      end

      # Never loop forever, whatever the plugin does
      def receive_with_timeout
        Timeout.timeout(5) { subject.receive(event) }
      end

      before(:each) do
        allow(subject).to receive(:sleep)
      end

      it "skips duplicate key errors identified by code" do
        calls = 0
        allow(collection).to receive(:insert_one) do
          calls += 1
          raise Mongo::Error::OperationFailure.new(duplicate_message, nil, :code => 11000, :code_name => "DuplicateKey")
        end
        expect { receive_with_timeout }.to_not raise_error
        expect(calls).to eq(1)
      end

      it "skips duplicate key errors identified by the message" do
        calls = 0
        allow(collection).to receive(:insert_one) do
          calls += 1
          raise StandardError, duplicate_message
        end
        expect { receive_with_timeout }.to_not raise_error
        expect(calls).to eq(1)
      end

      it "skips bulk writes failing only with duplicate key errors" do
        calls = 0
        allow(collection).to receive(:insert_one) do
          calls += 1
          result = { "writeErrors" => [{ "index" => 0, "code" => 11000, "errmsg" => "E11000 duplicate key error" }] }
          raise Mongo::Error::BulkWriteError.new(result)
        end
        expect { receive_with_timeout }.to_not raise_error
        expect(calls).to eq(1)
      end

      it "retries other errors" do
        calls = 0
        allow(collection).to receive(:insert_one) do
          calls += 1
          raise Mongo::Error::OperationFailure.new("[13]: not authorized", nil, :code => 13) if calls < 3
        end
        expect { receive_with_timeout }.to_not raise_error
        expect(calls).to eq(3)
      end

      it "retries bulk writes failing with other errors" do
        calls = 0
        allow(collection).to receive(:insert_one) do
          calls += 1
          if calls < 2
            raise Mongo::Error::BulkWriteError.new({ "writeErrors" => [{ "index" => 0, "code" => 11000, "errmsg" => "E11000 duplicate key error collection: test.events index: _id_ dup key" }, { "index" => 1, "code" => 121, "errmsg" => "Document failed validation" }] })
          end
        end
        expect { receive_with_timeout }.to_not raise_error
        expect(calls).to eq(2)
      end

      describe "with bulk inserts" do
        let(:config) {{
            "uri" => uri,
            "database" => database,
            "collection" => collection,
            "retry_delay" => 0,
            "bulk" => true,
            "bulk_size" => 2,
            "bulk_interval" => 60
        }}

        it "skips duplicate key errors and drops the stored batch" do
          calls = 0
          allow(collection).to receive(:insert_many) do
            calls += 1
            raise Mongo::Error::OperationFailure.new(duplicate_message, nil, :code => 11000)
          end
          Timeout.timeout(5) do
            2.times { subject.receive(LogStash::Event.new(properties)) }
            # the batch has been dropped, so a single new event doesn't flush anything
            subject.receive(LogStash::Event.new(properties))
          end
          expect(calls).to eq(1)
        end
      end
    end
  end
end
