defmodule Malachi.HttpTransportContract.ApplicationTest do
  use Malachi.Test.HttpContract, path: "/"
end

defmodule Malachi.HttpTransportContract.RouteTest do
  use Malachi.Test.HttpContract, path: "/health"
end
