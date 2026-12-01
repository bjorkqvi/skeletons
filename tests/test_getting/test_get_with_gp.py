import geo_parameters as gp
from geo_skeletons import PointSkeleton
from geo_skeletons.decorators import add_datavar, add_magnitude
import pytest
from geo_skeletons.errors import SkeletonError, ProjectionError, DirTypeError
import numpy as np
from geo_skeletons import logger 

logger.set_verbose(True)
@pytest.fixture
def wind_cls():

    @add_magnitude(gp.wind.Wind)
    @add_datavar(gp.wind.YWind('v'))
    @add_datavar(gp.wind.XWind('u'))
    class Wind(PointSkeleton):
        pass
    
    return Wind

def test_have_to_be_be_metaparameter():
    data = PointSkeleton.add_datavar(gp.wind.XWind)(lon=10, lat=50)
    with pytest.raises(SkeletonError):
        data._get_from_gp('u')


def test_get_trivial(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_u(0.4)
    np.testing.assert_almost_equal(data.get(gp.wind.XWind, verbose=True), 0.4)

def test_get_trivial_dir(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_dd(100)
    np.testing.assert_almost_equal(data.get(gp.wind.WindDir), 100)

def test_get_opposite_dir(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_dd(100)
    np.testing.assert_almost_equal(data.get(gp.wind.WindDirTo), 100+180)

def test_get_period():
    data = PointSkeleton.add_datavar(gp.wave.Tp)(lon=10, lat=50)
    data.set_tp(10)
    
    np.testing.assert_almost_equal(data.get(gp.wave.Tp), 10)

def test_get_period_inverse():
    data = PointSkeleton.add_datavar(gp.wave.Tp)(lon=10, lat=50)
    data.set_tp(10)
    
    np.testing.assert_almost_equal(data.get(gp.wave.Fp), 0.1)

def test_get_rotated_components_lonlat(wind_cls):
    data = wind_cls(lon=10, lat=50)
    
    data.set_u(3)
    data.set_v(4)

    np.testing.assert_almost_equal(data.get(gp.wind.WindDir), 216.86989765)
    np.testing.assert_almost_equal(data.get(gp.wind.Wind), 5)

    np.testing.assert_almost_equal(data.get(gp.wind.XWind), 3)
    np.testing.assert_almost_equal(data.get(gp.wind.YWind), 4)
    np.testing.assert_almost_equal(data.get(gp.wind.EastWind), 3)
    np.testing.assert_almost_equal(data.get(gp.wind.NorthWind), 4)

    np.testing.assert_almost_equal(data.get(gp.wind.XWind, wrt=(33,'W')), data.u(wrt=(33,'W')))
    np.testing.assert_almost_equal(data.get(gp.wind.YWind, wrt=(33,'W')), data.v(wrt=(33,'W')))

    with pytest.raises(ProjectionError):
        data.get(gp.wind.EastWind, wrt=(33,'W'))
        
    with pytest.raises(ProjectionError):
            data.get(gp.wind.NorthWind, wrt=(33,'W'))

def test_get_rotated_components_utm(wind_cls):
    data = wind_cls(x=571666, y=5539109, crs=(32, 'U'))
    
    data.set_u(3)
    data.set_v(4)


    np.testing.assert_almost_equal(data.get(gp.wind.WindDir, wrt='crs'), 216.86989765)
    np.testing.assert_almost_equal(data.get(gp.wind.WindDir), 217.63596957)
    np.testing.assert_almost_equal(data.get(gp.wind.WindDir, wrt='lonlat'), 217.63596957)
    np.testing.assert_almost_equal(data.get(gp.wind.Wind), 5)

    np.testing.assert_almost_equal(data.get(gp.wind.XWind), 3)
    np.testing.assert_almost_equal(data.get(gp.wind.YWind), 4)
    np.testing.assert_almost_equal(data.get(gp.wind.EastWind), data.u(wrt='lonlat'))
    np.testing.assert_almost_equal(data.get(gp.wind.NorthWind), data.v(wrt='lonlat'))

    np.testing.assert_almost_equal(data.get(gp.wind.XWind, wrt=(33,'W')), data.u(wrt=(33,'W')))
    np.testing.assert_almost_equal(data.get(gp.wind.YWind, wrt=(33,'W')), data.v(wrt=(33,'W')))

    with pytest.raises(ProjectionError):
        data.get(gp.wind.EastWind, wrt=(33,'W'))
        
    with pytest.raises(ProjectionError):
            data.get(gp.wind.NorthWind, wrt=(33,'W'))
